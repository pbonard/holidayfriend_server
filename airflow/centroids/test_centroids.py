"""python -m unittest test_centroids, with requirements.txt installed"""

import json
import os
import unittest
import uuid
from unittest import mock

import numpy as np

import centroids as c

NOW_MS = 1_790_000_000_000


def v7(ms, n=0):
    return str(uuid.UUID(int=(ms << 80) | (0x7 << 76) | (0x2 << 62) | n))


class FakePosts(c.Posts):
    """Posts' answers from rows as post and post_place hold them: what its sql gives"""

    def __init__(self, rows):
        super().__init__(None)
        self.rows = rows
        # each ask's place and limit
        self.asked = []

    def _newest(self, cutoff, limit, keep):
        return sorted((row["id"] for row in self.rows if row["id"] >= cutoff and keep(row)), reverse=True)[:limit]

    def of_country(self, country, cutoff, limit):
        self.asked.append((country, limit))
        return self._newest(cutoff, limit, lambda row: any(place[0] == country for place in row["places"]))

    def of_city(self, country, city, cutoff, limit):
        self.asked.append((f"{country}:{city}", limit))
        return self._newest(cutoff, limit, lambda row: (country, city) in row["places"])

    def of_all(self, cutoff, limit):
        self.asked.append(("", limit))
        return self._newest(cutoff, limit, lambda row: True)


class FakeMilvus:
    """The posts' vectors. missing is of the ids mysql has and milvus doesn't: gone or not indexed yet"""

    def __init__(self, rows, missing=()):
        self.vectors = {row["id"]: row["vector"] for row in rows if row["id"] not in set(missing)}
        self.got = []

    def get(self, collection_name, ids, output_fields):
        assert collection_name == c.POST_COLLECTION and output_fields == ["vector"]
        self.got.append(list(ids))
        # milvus doesn't keep ids' order
        return [
            {"id": post_id, "vector": self.vectors[post_id]} for post_id in reversed(ids) if post_id in self.vectors
        ]


class FakeStore:
    def __init__(self):
        self.data, self.ttl = {}, {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, ex=None):
        self.data[key], self.ttl[key] = value, ex


class FakeCursor:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, args):
        self.db.executed.append((sql, args))

    def fetchall(self):
        return self.db.result


class FakeDb:
    def __init__(self, result):
        self.result, self.executed = result, []

    def cursor(self):
        return FakeCursor(self)


def unit_rows(n, seed=0):
    return c.normalized(np.random.default_rng(seed).normal(size=(n, c.DIMENSION)).astype(np.float32))


def decoded(raw) -> np.ndarray:
    """A value the run wrote, which decodes"""
    centroids = c.decode(raw)
    assert centroids is not None
    return centroids


def post(i, vector, places):
    """The i-th post, made i seconds before NOW_MS: a bigger i is older. places are (country, city)s"""
    return {"id": v7(NOW_MS - i * 1000), "vector": vector.tolist(), "places": places}


PLACES = {"JP": ["Osaka", "Tokyo"], "KR": ["Busan", "Seoul", "Jeju"]}


def tastes(n, seed=3):
    """n unit vectors in 32 tastes, so there are centroids to find again: random ones have none, any centroids fit
    them"""
    directions = unit_rows(c.CLUSTERS, seed=seed)
    noise = np.random.default_rng(seed + 1).normal(scale=0.01, size=(n, c.DIMENSION))
    return c.normalized(directions[np.arange(n) % c.CLUSTERS] + noise)


class V7CutoffTest(unittest.TestCase):
    def test_ids_made_after_sort_at_or_above_it_and_before_below(self):
        cutoff = c.v7_cutoff(NOW_MS, 1)
        parsed = uuid.UUID(cutoff)
        self.assertEqual(parsed.version, 7)
        self.assertEqual(parsed.int >> 80, NOW_MS - 86_400_000)
        after = v7(NOW_MS - 86_400_000, 12345)
        before = str(uuid.UUID(int=((NOW_MS - 86_400_001) << 80) | (0x7FFF << 64) | (0xBFFF << 48) | 0xFFFFFFFFFFFF))
        self.assertGreaterEqual(after, cutoff)
        self.assertLess(before, cutoff)
        # and as mysql's BINARY(16) compares them, byte by byte
        self.assertGreaterEqual(uuid.UUID(after).bytes, uuid.UUID(cutoff).bytes)
        self.assertLess(uuid.UUID(before).bytes, uuid.UUID(cutoff).bytes)

    def test_a_window_before_the_epoch_starts_at_it(self):
        self.assertEqual(uuid.UUID(c.v7_cutoff(1000, 1)).int >> 80, 0)


class PostsTest(unittest.TestCase):
    def test_ids_come_back_as_milvus_strings(self):
        newest, older = v7(NOW_MS), v7(NOW_MS - 1000)
        db = FakeDb([(uuid.UUID(newest).bytes,), (uuid.UUID(older).bytes,)])
        cutoff = c.v7_cutoff(NOW_MS, 30)
        self.assertEqual(c.Posts(db).of_city("KR", "Seoul", cutoff, 100), [newest, older])
        sql, args = db.executed[0]
        self.assertIn("ORDER BY post_id DESC LIMIT", sql)
        self.assertEqual(args, ("KR", "Seoul", uuid.UUID(cutoff).bytes, 100))

    def test_a_country_counts_a_post_in_two_of_its_cities_once(self):
        db = FakeDb([])
        c.Posts(db).of_country("KR", c.v7_cutoff(NOW_MS, 30), 64)
        self.assertIn("SELECT DISTINCT post_id FROM post_place WHERE country = %s", db.executed[0][0])

    def test_all_is_of_post(self):
        db = FakeDb([])
        c.Posts(db).of_all(c.v7_cutoff(NOW_MS, 30), 64)
        self.assertIn("FROM post WHERE id >= %s ORDER BY id DESC", db.executed[0][0])

    def test_places_are_the_web_apps(self):
        places = c.load_places()
        self.assertEqual(len(places), 200)
        self.assertIn("Seoul", places["KR"])


class EncodingTest(unittest.TestCase):
    def test_round_trip_is_128_kib(self):
        centroids = unit_rows(c.CLUSTERS)
        raw = c.encode(centroids)
        self.assertEqual(len(raw), 128 * 1024)
        np.testing.assert_array_equal(c.decode(raw), centroids)

    def test_another_shape_is_none(self):
        self.assertIsNone(c.decode(None))
        self.assertIsNone(c.decode(b"\x00" * 16))


def pages_of(vectors, size=c.MILVUS_BATCH):
    return [vectors[i : i + size] for i in range(0, len(vectors), size)]


class FitTest(unittest.TestCase):
    def test_unit_centroids_and_the_count(self):
        centroids, count = c.fit(pages_of(unit_rows(200)), None)
        self.assertEqual(count, 200)
        self.assertEqual(centroids.shape, (c.CLUSTERS, c.DIMENSION))
        self.assertEqual(centroids.dtype, np.float32)
        np.testing.assert_allclose(np.linalg.norm(centroids, axis=1), 1, atol=1e-5)

    def test_yesterdays_keep_their_order(self):
        # 32 tight groups around known directions: started from them, centroid i stays near direction i
        directions = unit_rows(c.CLUSTERS, seed=1)
        noise = np.random.default_rng(2).normal(scale=0.01, size=(c.CLUSTERS * 10, c.DIMENSION))
        vectors = c.normalized(np.repeat(directions, 10, axis=0) + noise)
        centroids, _ = c.fit(pages_of(vectors), directions)
        cosines = np.sum(centroids * directions, axis=1)
        self.assertTrue(np.all(cosines > 0.99), cosines.min())

    def test_page_by_page_finds_the_tastes(self):
        # 5 pages of 32 tastes, the last one short: each taste ends up with a centroid of its own
        vectors = tastes(4_500)
        centroids, count = c.fit(pages_of(vectors), None)
        self.assertEqual(count, 4_500)
        directions = unit_rows(c.CLUSTERS, seed=3)
        nearest = np.max(directions @ centroids.T, axis=1)
        self.assertTrue(np.all(nearest > 0.99), nearest.min())


class VectorPagesTest(unittest.TestCase):
    def test_pages_in_ids_order_without_the_missing(self):
        rows = [post(i, unit_rows(1, seed=i)[0], []) for i in range(2500)]
        milvus = FakeMilvus(rows, missing=[rows[7]["id"]])
        pages = list(c.vector_pages(milvus, [row["id"] for row in rows]))
        self.assertEqual([len(ids) for ids in milvus.got], [1000, 1000, 500])
        self.assertEqual([len(page) for page in pages], [999, 1000, 500])
        np.testing.assert_array_equal(pages[0][7], np.asarray(rows[8]["vector"], dtype=np.float32))

    def test_a_page_milvus_has_none_of_is_skipped(self):
        rows = [post(i, unit_rows(1)[0], []) for i in range(1500)]
        milvus = FakeMilvus(rows, missing=[row["id"] for row in rows[:1000]])
        self.assertEqual([len(page) for page in c.vector_pages(milvus, [row["id"] for row in rows])], [500])


class RunTest(unittest.TestCase):
    def rows(self):
        # 30 posts a taste: with a few, a run can still merge two tastes the next one splits
        n = c.CLUSTERS * 30
        vectors = tastes(n)
        # the newest 64 in Seoul, the rest in Busan, the newest 10 in Tokyo too
        return [
            post(i, vectors[i], [("KR", "Seoul" if i < 64 else "Busan")] + ([("JP", "Tokyo")] if i < 10 else []))
            for i in range(n)
        ]

    def test_lists_the_countries_with_min_posts(self):
        posts = FakePosts(self.rows())
        self.assertEqual(c.run_list(posts, PLACES, c.v7_cutoff(NOW_MS, 30)), ["KR"])
        # a country's first MIN_POSTS are enough to know
        self.assertEqual(posts.asked, [("JP", c.MIN_POSTS), ("KR", c.MIN_POSTS)])

    def test_a_country_writes_its_key_and_its_cities_with_min_posts(self):
        rows, store = self.rows(), FakeStore()
        written = c.run_country(FakePosts(rows), FakeMilvus(rows), store, PLACES, "KR", c.v7_cutoff(NOW_MS, 30), 20_000)
        # Jeju has none
        self.assertEqual(
            written,
            {
                "holidayfriend:centroids:KR": 960,
                "holidayfriend:centroids:KR:Busan": 896,
                "holidayfriend:centroids:KR:Seoul": 64,
            },
        )
        for key in written:
            self.assertEqual(decoded(store.data[key]).shape, (c.CLUSTERS, c.DIMENSION))
            self.assertEqual(store.ttl[key], c.SCOPED_TTL_SECONDS)

    def test_a_place_under_min_posts_is_left_as_it_is(self):
        rows, store = self.rows(), FakeStore()
        store.data["holidayfriend:centroids:JP"] = b"yesterday's"
        written = c.run_country(FakePosts(rows), FakeMilvus(rows), store, PLACES, "JP", c.v7_cutoff(NOW_MS, 30), 100)
        self.assertEqual(written, {})
        self.assertEqual(store.data, {"holidayfriend:centroids:JP": b"yesterday's"})

    def test_a_key_takes_its_newest_max_posts(self):
        rows = self.rows()
        posts, milvus = FakePosts(rows), FakeMilvus(rows)
        written = c.run_country(posts, milvus, None, PLACES, "KR", c.v7_cutoff(NOW_MS, 30), 100)
        self.assertEqual(written["holidayfriend:centroids:KR:Seoul"], 64)
        self.assertEqual(posts.asked, [("KR", 100), ("KR:Busan", 100), ("KR:Seoul", 100), ("KR:Jeju", 100)])
        newest = [row["id"] for row in rows]
        # Jeju has no ids, so nothing to get
        self.assertEqual(milvus.got, [newest[:100], newest[64:164], newest[:64]])

    def test_a_key_milvus_has_too_few_of_stays(self):
        rows, store = self.rows(), FakeStore()
        seoul = [row["id"] for row in rows[:64]]
        milvus = FakeMilvus(rows, missing=seoul[:40])
        written = c.run_country(FakePosts(rows), milvus, store, PLACES, "KR", c.v7_cutoff(NOW_MS, 30), 20_000)
        self.assertNotIn("holidayfriend:centroids:KR:Seoul", written)
        self.assertNotIn("holidayfriend:centroids:KR:Seoul", store.data)
        self.assertEqual(written["holidayfriend:centroids:KR"], 920)

    def test_posts_before_the_window_are_left_out(self):
        rows = self.rows()
        # a day's window: the posts are a second apart, so all of them are in it but for those moved back
        for row in rows[500:]:
            row["id"] = v7(NOW_MS - 2 * 86_400_000)
        written = c.run_global(FakePosts(rows), FakeMilvus(rows), None, c.v7_cutoff(NOW_MS, 1), 20_000)
        self.assertEqual(written, {c.GLOBAL_KEY: 500})

    def test_global_never_expires_and_a_second_run_starts_from_the_first(self):
        rows, store = self.rows(), FakeStore()
        cutoff = c.v7_cutoff(NOW_MS, 30)
        self.assertEqual(c.run_global(FakePosts(rows), FakeMilvus(rows), store, cutoff, 20_000), {c.GLOBAL_KEY: 960})
        self.assertIsNone(store.ttl[c.GLOBAL_KEY])
        first = decoded(store.data[c.GLOBAL_KEY])
        c.run_global(FakePosts(rows), FakeMilvus(rows), store, cutoff, 20_000)
        second = decoded(store.data[c.GLOBAL_KEY])
        # the same posts from the same start: each centroid stays where it was
        self.assertTrue(np.all(np.sum(first * second, axis=1) > 0.99))

    def test_no_posts_writes_nothing(self):
        store = FakeStore()
        cutoff = c.v7_cutoff(NOW_MS, 30)
        self.assertEqual(c.run_list(FakePosts([]), PLACES, cutoff), [])
        self.assertEqual(c.run_global(FakePosts([]), FakeMilvus([]), store, cutoff, 20_000), {})
        self.assertEqual(c.run_country(FakePosts([]), FakeMilvus([]), store, PLACES, "KR", cutoff, 20_000), {})
        self.assertEqual(store.data, {})


class MainTest(unittest.TestCase):
    def test_list_prints_the_countries_as_json_without_milvus(self):
        db = FakeDb([(uuid.UUID(v7(NOW_MS, n)).bytes,) for n in range(c.MIN_POSTS)])
        with (
            mock.patch.object(c, "mysql_client", return_value=mock.Mock(cursor=db.cursor)),
            mock.patch("pymilvus.MilvusClient") as milvus,
            mock.patch.dict(os.environ, {"CENTROIDS_NOW_MS": str(NOW_MS)}),
            mock.patch("builtins.print") as printed,
        ):
            c.main(["list"])
        # every country has MIN_POSTS here
        self.assertEqual(len(json.loads(printed.call_args.args[0])), 200)
        self.assertEqual(len(db.executed), 200)
        # the cutoff of CENTROIDS_NOW_MS, 180 days before it
        self.assertEqual(db.executed[0][1][1], uuid.UUID(c.v7_cutoff(NOW_MS, 180)).bytes)
        milvus.assert_not_called()

    def test_another_command_or_a_cap_under_min_posts_is_refused(self):
        for args in ([], ["country"], ["city", "KR"], ["global", "KR"]):
            with self.assertRaises(SystemExit):
                c.main(args)
        with mock.patch.dict(os.environ, {"CENTROIDS_MAX_POSTS": "63"}), self.assertRaises(SystemExit):
            c.main(["global"])


if __name__ == "__main__":
    unittest.main()
