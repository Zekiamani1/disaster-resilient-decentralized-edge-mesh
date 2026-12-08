import importlib.util
import os
import unittest


@unittest.skipUnless(
    os.getenv("EDGE_MESH_REQUIRE_IMPORT_TEST") == "1"
    or all(importlib.util.find_spec(name) for name in ("fastapi", "pydantic", "icmplib", "psutil")),
    "application dependencies are installed in the Docker image, not this host",
)
class AppImportTests(unittest.TestCase):
    def test_app_imports_as_package(self):
        from agent.main import app

        self.assertEqual(app.title, "Edge Node Service (node1)")


if __name__ == "__main__":
    unittest.main()
