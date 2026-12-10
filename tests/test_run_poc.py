import os
import subprocess
import tempfile
import unittest
from pathlib import Path


class LauncherTests(unittest.TestCase):
    def test_existing_lab_stops_before_network_changes(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            fake_docker = Path(temp_dir) / "docker"
            fake_docker.write_text(
                "#!/bin/sh\n"
                "if [ \"$1\" = info ]; then exit 0; fi\n"
                "if [ \"$1\" = container ] && [ \"$2\" = inspect ]; then exit 0; fi\n"
                "exit 99\n"
            )
            fake_docker.chmod(0o755)
            env = {**os.environ, "PATH": f"{temp_dir}{os.pathsep}{os.environ['PATH']}"}
            root = Path(__file__).resolve().parents[1]
            completed = subprocess.run(["bash", "run_poc.sh"], cwd=root, env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(completed.returncode, 1)
        self.assertIn("Existing edge-mesh-cnp lab found", completed.stderr)


if __name__ == "__main__":
    unittest.main()
