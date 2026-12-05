import json
import unittest
from pathlib import Path

from changed_services import select_services

SERVICES = json.loads((Path(__file__).parent.parent / "services.json").read_text())


def names(files):
    return [s["name"] for s in select_services(SERVICES, files)]


class SelectServicesTest(unittest.TestCase):
    def test_the_rust_files_select_the_server(self):
        self.assertEqual(names(["backend/src/profile.rs"]), ["server"])
        self.assertEqual(names(["backend/Cargo.lock"]), ["server"])
        # the server compiles every proto, the go services use the code generated into backend/common/proto
        self.assertEqual(names(["backend/proto/post.proto"]), ["server"])

    def test_the_go_files_select_the_vector_service(self):
        self.assertEqual(names(["backend/vector/internal/root.go"]), ["vector"])
        self.assertEqual(names(["backend/common/proto/post.pb.go"]), ["vector"])
        self.assertEqual(names(["backend/go.sum"]), ["vector"])

    def test_the_centroids_job_selects_its_image(self):
        self.assertEqual(names(["airflow/centroids/requirements.txt"]), ["centroids"])
        self.assertEqual(names(["airflow/centroids/centroids.py"]), ["centroids"])
        # the dag and the config maps are applied by hand
        self.assertEqual(names(["airflow/dags/holidayfriend_centroids.py", "airflow/kustomization.yaml"]), [])

    def test_a_change_of_both_selects_both(self):
        self.assertEqual(names(["backend/src/main.rs", "backend/vector/main.go"]), ["server", "vector"])

    def test_files_outside_the_backend_select_nothing(self):
        self.assertEqual(names(["README.md", "k8s/helm/values.yaml", "k8s/config-map.yaml"]), [])

    def test_a_folder_sharing_a_prefix_is_not_the_backend(self):
        self.assertEqual(names(["backendx/main.rs"]), [])

    def test_the_pipeline_itself_selects_every_service(self):
        for f in [".github/services.json", ".github/workflows/services.yml", ".github/scripts/deploy_tags.py"]:
            self.assertEqual(len(names([f])), len(SERVICES), f)

    def test_an_unknown_previous_commit_selects_every_service(self):
        self.assertEqual(len(names(None)), len(SERVICES))


if __name__ == "__main__":
    unittest.main()
