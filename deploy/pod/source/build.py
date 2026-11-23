"""Acquire pinned inputs outside the builder, then build an isolated image.

Private mirror credentials stay in the operator's tea/Git environment. Supply
SOURCE_ARCHIVE or preseed /var/cache/fleet/dsh-source/<commit>.tar.gz on workers.
The Docker build context contains only the recipe, policy and verified inputs.
"""

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import urllib.request
from pathlib import Path

here = Path(__file__).resolve().parent
lock = json.loads((here / "lock.json").read_text())
docker = os.environ.get("DOCKER", "docker")
tag = os.environ["TAG"]


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def verify(path, expected):
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != expected:
        raise RuntimeError(f"Checksum mismatch: {path.name}: {actual}")


base_id = run(docker, "image", "inspect", lock["base_image"], "--format", "{{.Id}}")
if base_id != lock["base_image_id"]:
    raise RuntimeError("Toolchain image differs from the reviewed lock; refusing build")
# Give the verified local content a dedicated name, so other build/deploy jobs
# updating fleet-pod tags cannot change our input midway through this build.
base_tag = "fleet-toolchain:" + base_id.removeprefix("sha256:")
subprocess.run([docker, "tag", base_id, base_tag], check=True)
archive = Path(os.environ.get("SOURCE_ARCHIVE", f"/var/cache/fleet/dsh-source/{lock['commit']}.tar.gz"))
if not archive.is_file():
    raise RuntimeError(
        f"Supply SOURCE_ARCHIVE from {lock['mirror']}/archive/{lock['commit']}.tar.gz; "
        "mirror credentials must not enter the Docker build"
    )
verify(archive, lock["archive_sha256"])
with tempfile.TemporaryDirectory(prefix="fleet-source-build-") as temp:
    context = Path(temp)
    shutil.copy2(here.parent / "Dockerfile", context / "Dockerfile")
    shutil.copytree(here, context / "source", ignore=shutil.ignore_patterns("__pycache__"))
    inputs = context / "inputs"
    inputs.mkdir()
    shutil.copy2(archive, inputs / "source.tar.gz")
    urllib.request.urlretrieve(lock["pnpm_url"], inputs / "pnpm.tgz")
    verify(inputs / "pnpm.tgz", lock["pnpm_sha256"])
    subprocess.run(
        [
            docker,
            "build",
            "--build-arg",
            f"TOOLCHAIN_IMAGE={base_tag}",
            "--build-arg",
            f"SOURCE_COMMIT={lock['commit']}",
            "-t",
            tag,
            str(context),
        ],
        check=True,
    )
image_id = run(docker, "image", "inspect", tag, "--format", "{{.Id}}")
receipt = {
    "image_id": image_id,
    "tag": tag,
    "source": lock,
    "dockerfile_sha256": hashlib.sha256((here.parent / "Dockerfile").read_bytes()).hexdigest(),
}
cache = Path(os.environ.get("BUILD_RECEIPTS", "/var/cache/fleet/pod"))
cache.mkdir(parents=True, exist_ok=True)
(cache / (tag.replace(":", "-") + ".json")).write_text(json.dumps(receipt, indent=2) + "\n")
print(json.dumps({"image_id": image_id, "tag": tag}))
