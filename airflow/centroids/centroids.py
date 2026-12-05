"""The posts' centroids: once a day (the holidayfriend_centroids dag) the recent posts' vectors are clustered with k-means
into 32 tastes per place, and each place's are kept in valkey for the server to read.

A key's value is 32 unit vectors of 1024 float32, little endian, one after the other: 128 KiB. a reader tries the most
specific key first:
  holidayfriend:centroids:{country}:{city}  a city with MIN_POSTS recent posts or more
  holidayfriend:centroids:{country}         a country with MIN_POSTS recent posts or more, all its cities'
  holidayfriend:centroids:global            every recent post, for a country with too few
A post in two cities counts in both. a place's keys expire after SCOPED_TTL_SECONDS: a place that falls under
MIN_POSTS stops being clustered, and its key goes after it. global never expires.

Each key's posts are its newest MAX_POSTS since the window's start, or all if it has fewer. mysql gives their ids:
post_place's (country, city) index ends in the time ordered post_id, so a city's newest are a short read of it, and
post's primary key is the global key's. milvus gives their vectors a page at a time, clustered as they come, so memory
is one page however many posts there are. a key whose posts come to fewer than MIN_POSTS is left as it is. the places
are cities.json's, the web app's list that gen_cities.mjs writes.

Each key starts from its previous centroids when it has them, so a taste keeps its index from one day to the next as
long as the posts don't move much.

  centroids.py list            the countries with MIN_POSTS posts or more, as json, for the dag's country tasks
  centroids.py country KR      KR's key and its cities' with MIN_POSTS posts or more
  centroids.py global          the global key

env: MILVUS_URL, MYSQL_* and VALKEY_* of the holidayfriend config map, the mysql secret's MYSQL_USERNAME and
MYSQL_PASSWORD, VALKEY_PASSWORD. CENTROIDS_RECENT_DAYS (180) is the window and CENTROIDS_NOW_MS its end, now without
it: the dag gives each of a run's pods the same. CENTROIDS_MAX_POSTS (MAX_POSTS) is the posts a key is clustered on at
most. CENTROIDS_DRY_RUN=1 clusters without valkey: nothing is read from it or written.
"""

import itertools
import json
import logging
import os
import sys
import time
import uuid

import numpy as np

CLUSTERS = 32
# bge-m3's, as the vector service's Dimension
DIMENSION = 1024
MIN_POSTS = 64
# a key's newest posts that are clustered: about 600 a centroid, its mean barely moves with more, they'd only be more to
# read. more clusters want more
MAX_POSTS = 20_000
KEY_PREFIX = "holidayfriend:centroids"
GLOBAL_KEY = f"{KEY_PREFIX}:global"
# a week: a few failed runs still leave the places' centroids there
SCOPED_TTL_SECONDS = 7 * 24 * 60 * 60
# the vector service's collection
POST_COLLECTION = "post"
MILVUS_BATCH = 1_000
# the web app's countries and their cities, as gen_cities.mjs writes them
PLACES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cities.json")
# where a kubernetes pod operator's pod leaves what its task returns
XCOM_PATH = "/airflow/xcom/return.json"

log = logging.getLogger("centroids")


def v7_cutoff(now_ms: int, days: int) -> str:
    """The smallest v7 id of `days` before now: every post id at or above it was made since then.
    as holidayfriend-server's v7_days_before. v7 ids start with their millisecond, so they sort by time"""
    cutoff_ms = max(now_ms - days * 24 * 60 * 60 * 1000, 0)
    # version 7 and variant 10, the rest zeros
    return str(uuid.UUID(int=(cutoff_ms << 80) | (0x7 << 76) | (0x2 << 62)))


def country_key(country: str) -> str:
    return f"{KEY_PREFIX}:{country}"


def city_key(country: str, city: str) -> str:
    return f"{KEY_PREFIX}:{country}:{city}"


class Posts:
    """The ids of mysql's posts since cutoff, newest first, limit of them at most. BINARY(16) there, strings in
    milvus"""

    def __init__(self, db):
        self.db = db

    def _ids(self, sql: str, *args) -> list:
        with self.db.cursor() as cursor:
            cursor.execute(sql, args)
            return [str(uuid.UUID(bytes=bytes(row[0]))) for row in cursor.fetchall()]

    def of_country(self, country: str, cutoff: str, limit: int) -> list:
        # distinct: a post in two of the country's cities has a row for each
        return self._ids(
            "SELECT DISTINCT post_id FROM post_place WHERE country = %s AND post_id >= %s"
            " ORDER BY post_id DESC LIMIT %s",
            country, uuid.UUID(cutoff).bytes, limit,
        )

    def of_city(self, country: str, city: str, cutoff: str, limit: int) -> list:
        # (country, city)'s index, read backwards from its newest
        return self._ids(
            "SELECT post_id FROM post_place WHERE country = %s AND city = %s AND post_id >= %s"
            " ORDER BY post_id DESC LIMIT %s",
            country, city, uuid.UUID(cutoff).bytes, limit,
        )

    def of_all(self, cutoff: str, limit: int) -> list:
        return self._ids(
            "SELECT id FROM post WHERE id >= %s ORDER BY id DESC LIMIT %s", uuid.UUID(cutoff).bytes, limit
        )


def vector_pages(milvus, ids: list):
    """The vectors of the posts of ids, a page of MILVUS_BATCH at a time in ids' order. a post milvus doesn't have,
    gone or not indexed yet, is left out"""
    for start in range(0, len(ids), MILVUS_BATCH):
        page = ids[start : start + MILVUS_BATCH]
        found = {
            row["id"]: row["vector"]
            for row in milvus.get(collection_name=POST_COLLECTION, ids=page, output_fields=["vector"])
        }
        vectors = [found[post_id] for post_id in page if post_id in found]
        if vectors:
            yield np.asarray(vectors, dtype=np.float32)


def load_places(path: str = PLACES_PATH) -> dict:
    with open(path) as places:
        return json.load(places)


def normalized(matrix: np.ndarray) -> np.ndarray:
    """Each row to length 1, a zero row stays zero"""
    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    return (matrix / np.where(norms == 0, 1, norms)).astype(np.float32)


def encode(centroids: np.ndarray) -> bytes:
    return centroids.astype("<f4").tobytes()


def decode(raw) -> np.ndarray | None:
    """The centroids of a key's value, None for none or one of another shape: a run then starts over with k-means++"""
    if raw is None or len(raw) != CLUSTERS * DIMENSION * 4:
        return None
    return np.frombuffer(raw, dtype="<f4").reshape(CLUSTERS, DIMENSION).astype(np.float32)


def fit(pages, previous: np.ndarray | None) -> tuple:
    """CLUSTERS unit centroids of the pages' vectors and how many there were, a page at a time: memory is one page
    however many there are. the vectors are unit already, ollama's /api/embed gives them so and the vector service
    keeps them as they come: k-means on them is cosine's, |a-b|^2 = 2 - 2cos. it starts from previous, or from
    k-means++ on the first page, which needs CLUSTERS posts or more. each page moves each centroid toward the posts
    nearest it, by their share of all the posts it has had so far: a running mean, so a later page counts no more than
    an earlier one"""
    from sklearn.cluster import MiniBatchKMeans

    kmeans = MiniBatchKMeans(
        n_clusters=CLUSTERS,
        init=previous if previous is not None else "k-means++",
        n_init=1,
        batch_size=MILVUS_BATCH,
        random_state=0,
    )
    count = 0
    for page in pages:
        kmeans.partial_fit(page)
        count += len(page)
    # a mean of unit vectors is shorter than one, the more so the more they spread
    return normalized(kmeans.cluster_centers_), count


def cluster(store, key: str, pages, minimum: int) -> int:
    """Clusters the pages' posts and, with a store, keeps them as the key's centroids: the posts it clustered. fewer
    than minimum leave the key as it is: 0"""
    pages = iter(pages)
    first = next(pages, None)
    # a full first page has MIN_POSTS or more, a short one is all there is
    if first is None or len(first) < minimum:
        log.info("%s: %d posts, too few: the key stays as it is", key, 0 if first is None else len(first))
        return 0
    old = decode(store.get(key)) if store is not None else None
    centroids, count = fit(itertools.chain([first], pages), old)
    if store is not None:
        # a set replaces the key whole, a reader never sees half of one
        store.set(key, encode(centroids), ex=None if key == GLOBAL_KEY else SCOPED_TTL_SECONDS)
    log.info("%s: %d posts, %s", key, count, "from yesterday's" if old is not None else "k-means++")
    return count


def run_list(posts: Posts, places: dict, cutoff: str) -> list:
    """The countries with MIN_POSTS posts or more, a pod each: the others have no key, and no city of theirs has.
    their first MIN_POSTS ids are enough to know"""
    return [country for country in sorted(places) if len(posts.of_country(country, cutoff, MIN_POSTS)) >= MIN_POSTS]


def run_country(posts: Posts, milvus, store, places: dict, country: str, cutoff: str, max_posts: int) -> dict:
    """The country's key, then its cities': the posts each clustered. a place whose posts come to fewer than MIN_POSTS
    is left as it is"""
    keyed = [(country_key(country), posts.of_country(country, cutoff, max_posts))]
    for city in places.get(country, []):
        keyed.append((city_key(country, city), posts.of_city(country, city, cutoff, max_posts)))
    written = {}
    for key, ids in keyed:
        count = cluster(store, key, vector_pages(milvus, ids), MIN_POSTS)
        if count:
            written[key] = count
    return written


def run_global(posts: Posts, milvus, store, cutoff: str, max_posts: int) -> dict:
    """Every post's key: posts enough for CLUSTERS centroids are enough"""
    count = cluster(store, GLOBAL_KEY, vector_pages(milvus, posts.of_all(cutoff, max_posts)), CLUSTERS)
    return {GLOBAL_KEY: count} if count else {}


def mysql_client():
    import pymysql

    host, port = os.environ["MYSQL_URL"].split(":")
    return pymysql.connect(
        host=host,
        port=int(port),
        user=os.environ["MYSQL_USERNAME"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
        read_timeout=300,
    )


def valkey_client():
    import valkey

    return valkey.Valkey(
        host=os.environ["VALKEY_HOST"],
        port=int(os.environ["VALKEY_PORT"]),
        username=os.environ["VALKEY_USERNAME"],
        password=os.environ["VALKEY_PASSWORD"],
        ssl=True,
        ssl_ca_certs=os.environ["VALKEY_CA_CERT_PATH"],
        # the certificate is the service's name, as backend/common/valkey.go's ServerName
        ssl_check_hostname=True,
        socket_timeout=30,
    )


def main(args: list):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args not in (["list"], ["global"]) and not (len(args) == 2 and args[0] == "country"):
        raise SystemExit("usage: centroids.py list | country <code> | global")
    recent_days = int(os.environ.get("CENTROIDS_RECENT_DAYS", "180"))
    max_posts = int(os.environ.get("CENTROIDS_MAX_POSTS", str(MAX_POSTS)))
    if max_posts < MIN_POSTS:
        raise SystemExit(f"CENTROIDS_MAX_POSTS under {MIN_POSTS} leaves no key enough posts")
    dry_run = os.environ.get("CENTROIDS_DRY_RUN") == "1"
    now_ms = int(os.environ.get("CENTROIDS_NOW_MS") or time.time() * 1000)
    cutoff = v7_cutoff(now_ms, recent_days)
    db = mysql_client()
    milvus = store = None
    try:
        posts = Posts(db)
        if args == ["list"]:
            countries = run_list(posts, load_places(), cutoff)
            log.info("%d countries with %d posts or more since %s", len(countries), MIN_POSTS, cutoff)
            # the pod operator's sidecar reads it as the task's return value
            if os.path.isdir(os.path.dirname(XCOM_PATH)):
                with open(XCOM_PATH, "w") as xcom:
                    json.dump(countries, xcom)
            print(json.dumps(countries))
            return
        from pymilvus import MilvusClient

        milvus = MilvusClient(uri=os.environ["MILVUS_URL"], timeout=30)
        store = None if dry_run else valkey_client()
        if args[0] == "country":
            written = run_country(posts, milvus, store, load_places(), args[1], cutoff, max_posts)
        else:
            written = run_global(posts, milvus, store, cutoff, max_posts)
    finally:
        db.close()
        if milvus is not None:
            milvus.close()
        if store is not None:
            store.close()
    log.info("%s %d keys since %s", "clustered, dry run, kept none of" if dry_run else "wrote", len(written), cutoff)


if __name__ == "__main__":
    main(sys.argv[1:])
