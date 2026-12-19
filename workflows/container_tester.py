#!/usr/bin/env python3
"""
Portable Container Testing Tool for NeuroContainers

This tool provides a unified interface for testing containers across different
container runtimes (Docker, Apptainer/Singularity) and storage systems (CVMFS).

Features:
- Multi-runtime support (Docker, Apptainer, Singularity)
- CVMFS integration for distributed container access
- Test definition extraction from embedded YAML files
- Automatic test execution for release PRs
- Portable test execution environment
"""

import argparse
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
import weakref
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import yaml

from builder.release_artifact import (
    ReleaseArtifactError,
    normalise_image_basename,
    read_release_metadata,
    release_filename,
)


class ContainerRuntime:
    """Base class for container runtime implementations"""

    def __init__(self):
        self.name = self.__class__.__name__.lower()

    def is_available(self) -> bool:
        """Check if the runtime is available on the system"""
        raise NotImplementedError

    def run_test(
        self,
        container_ref: str,
        test_script: str,
        volumes: List[Dict[str, str]] = None,
        gpu: bool = False,
        working_dir: str = "/test",
        clean_env: bool = False,
    ) -> subprocess.CompletedProcess:
        """Run a test script in the container"""
        raise NotImplementedError

    def extract_file(
        self, container_ref: str, file_path: str, output_path: str
    ) -> bool:
        """Extract a file from the container"""
        raise NotImplementedError


class DockerRuntime(ContainerRuntime):
    """Docker container runtime implementation"""

    def __init__(self):
        super().__init__()
        self.name = "docker"

    def is_available(self) -> bool:
        return shutil.which("docker") is not None

    def run_test(
        self,
        container_ref: str,
        test_script: str,
        volumes: List[Dict[str, str]] = None,
        gpu: bool = False,
        working_dir: str = "/test",
        clean_env: bool = False,
    ) -> subprocess.CompletedProcess:
        cmd = ["docker", "run", "--rm"]

        # Add volumes
        if volumes:
            for vol in volumes:
                cmd.extend(["-v", f"{vol['host']}:{vol['container']}"])

        # Add GPU support
        if gpu:
            cmd.extend(["--gpus", "all"])

        # Set working directory
        cmd.extend(["-w", working_dir])

        # Add container and command
        cmd.extend([container_ref, "bash", "-c", test_script])

        return subprocess.run(cmd, capture_output=True, text=True)

    def extract_file(
        self, container_ref: str, file_path: str, output_path: str
    ) -> bool:
        try:
            # Create a temporary container to extract the file
            result = subprocess.run(
                ["docker", "create", container_ref], capture_output=True, text=True
            )

            if result.returncode != 0:
                return False

            container_id = result.stdout.strip()

            try:
                # Copy file from container
                subprocess.run(
                    ["docker", "cp", f"{container_id}:{file_path}", output_path],
                    check=True,
                )
                return True
            finally:
                # Clean up temporary container
                subprocess.run(["docker", "rm", container_id], capture_output=True)
        except subprocess.CalledProcessError:
            return False


class ApptainerRuntime(ContainerRuntime):
    """Apptainer/Singularity container runtime implementation"""

    def __init__(self):
        super().__init__()
        self.name = "apptainer"

    def is_available(self) -> bool:
        return (
            shutil.which("apptainer") is not None
            or shutil.which("singularity") is not None
        )

    def _get_command(self) -> str:
        """Get the appropriate command (apptainer or singularity)"""
        if shutil.which("apptainer"):
            return "apptainer"
        elif shutil.which("singularity"):
            return "singularity"
        else:
            raise RuntimeError("Neither apptainer nor singularity found")

    def run_test(
        self,
        container_ref: str,
        test_script: str,
        volumes: List[Dict[str, str]] = None,
        gpu: bool = False,
        working_dir: str = "/test",
        clean_env: bool = False,
    ) -> subprocess.CompletedProcess:
        cmd = [self._get_command(), "exec"]
        env = None

        if clean_env:
            cmd.append("--cleanenv")
            cmd.extend(["--no-mount", "hostfs"])
            env = os.environ.copy()
            for key in (
                "APPTAINER_BIND",
                "APPTAINER_BINDPATH",
                "SINGULARITY_BIND",
                "SINGULARITY_BINDPATH",
            ):
                env.pop(key, None)

        # Add volumes (bind mounts)
        if volumes:
            for vol in volumes:
                cmd.extend(["-B", f"{vol['host']}:{vol['container']}"])

        # Add GPU support
        if gpu:
            cmd.append("--nv")

        # For Apptainer, only set working directory if it exists or we have volumes mounted
        if volumes:
            cmd.extend(["--pwd", working_dir])

        # Add container and command - modify script to handle working directory if needed
        if not volumes and working_dir != "/":
            # If no volumes mounted, don't try to cd to /test, just run in root
            final_script = test_script
        else:
            final_script = test_script

        cmd.extend([container_ref, "bash", "-c", final_script])

        return subprocess.run(cmd, capture_output=True, text=True, env=env)

    def extract_file(
        self, container_ref: str, file_path: str, output_path: str
    ) -> bool:
        try:
            cmd = [self._get_command(), "exec", container_ref, "cat", file_path]
            result = subprocess.run(cmd, capture_output=True)

            if result.returncode == 0:
                with open(output_path, "wb") as f:
                    f.write(result.stdout)
                return True
        except subprocess.CalledProcessError:
            pass
        return False


class CVMFSContainerLocator:
    """Locate containers in CVMFS"""

    def __init__(self, cvmfs_base: str = "/cvmfs/neurodesk.ardc.edu.au"):
        self.cvmfs_base = cvmfs_base

    def is_available(self) -> bool:
        """Check if CVMFS is mounted and accessible"""
        return os.path.exists(self.cvmfs_base) and os.path.isdir(self.cvmfs_base)

    def find_container(self, name: str, version: str) -> Optional[str]:
        """Find a container in CVMFS by name and version"""
        # Common CVMFS container paths
        potential_paths = [
            f"{self.cvmfs_base}/containers/{name}_{version}.sif",
            f"{self.cvmfs_base}/containers/{name}/{version}.sif",
            f"{self.cvmfs_base}/singularity/{name}_{version}.sif",
            f"{self.cvmfs_base}/singularity/{name}/{version}.sif",
        ]

        for path in potential_paths:
            if os.path.exists(path):
                return path

        return None

    def list_containers(self, name_filter: str = None) -> List[Dict[str, str]]:
        """List available containers in CVMFS"""
        containers = []

        container_dirs = [
            f"{self.cvmfs_base}/containers",
            f"{self.cvmfs_base}/singularity",
        ]

        for container_dir in container_dirs:
            if not os.path.exists(container_dir):
                continue

            for item in os.listdir(container_dir):
                if item.endswith(".sif"):
                    # Parse name_version.sif format
                    name_version = item[:-4]
                    if "_" in name_version:
                        name, version = name_version.rsplit("_", 1)
                        if not name_filter or name_filter in name:
                            containers.append(
                                {
                                    "name": name,
                                    "version": version,
                                    "path": os.path.join(container_dir, item),
                                }
                            )

        return containers


class TestDefinitionExtractor:
    """Extract test definitions from containers and YAML files"""

    def __init__(self, runtime: ContainerRuntime):
        self.runtime = runtime

    def _ensure_builtin_tests(
        self, tests: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Ensure core builtin checks are present in the test list"""
        default_test = {
            "name": "Simple Deploy Bins/Path Test",
            "builtin": "test_deploy.sh",
        }

        if not any(
            isinstance(test, dict) and test.get("builtin") == default_test["builtin"]
            for test in tests
        ):
            tests.insert(0, dict(default_test))

        return tests

    def extract_from_container(self, container_ref: str) -> Optional[Dict[str, Any]]:
        """Extract test definitions from embedded YAML in container"""
        # Try to extract build.yaml from container
        with tempfile.NamedTemporaryFile(
            mode="w+", suffix=".yaml", delete=False
        ) as temp_file:
            if self.runtime.extract_file(container_ref, "/build.yaml", temp_file.name):
                try:
                    with open(temp_file.name, "r") as f:
                        build_config = yaml.safe_load(f)
                    os.unlink(temp_file.name)
                    return self._extract_tests_from_config(build_config)
                finally:
                    if os.path.exists(temp_file.name):
                        os.unlink(temp_file.name)

        return None

    def extract_from_file(self, config_path: str) -> Optional[Dict[str, Any]]:
        """Extract test definitions from a YAML file"""
        try:
            with open(config_path, "r") as f:
                config = yaml.safe_load(f)
            return self._extract_tests_from_config(config)
        except (FileNotFoundError, yaml.YAMLError):
            return None

    def _extract_tests_from_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """Extract test definitions from a fulltest-style configuration."""
        tests = []

        if "tests" in config:
            tests.extend(config["tests"])

        self._ensure_builtin_tests(tests)

        return {
            "name": config.get("name", "unknown"),
            "version": config.get("version", "unknown"),
            "tests": tests,
        }

    def default_test_config(
        self,
        name: str = "unknown",
        version: str = "unknown",
    ) -> Dict[str, Any]:
        """Return the minimal builtin deploy test configuration."""

        tests: List[Dict[str, Any]] = []
        self._ensure_builtin_tests(tests)

        return {
            "name": name,
            "version": version,
            "tests": tests,
        }


_ACQUISITION_PREFIX = ".acquisition-"


def _locked_directory(parent: Path) -> tuple[Path, int]:
    while True:
        directory = Path(tempfile.mkdtemp(prefix=_ACQUISITION_PREFIX, dir=parent))
        try:
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        except FileNotFoundError:
            continue
        fcntl.flock(fd, fcntl.LOCK_EX)
        # A sweep may have removed the directory before this lock was taken.
        try:
            if os.stat(directory).st_ino == os.fstat(fd).st_ino:
                return directory, fd
        except FileNotFoundError:
            pass
        os.close(fd)


def remove_orphaned_acquisitions(cache_dir: Path) -> int:
    """Remove acquisition directories whose owning process has exited."""
    removed = 0
    for directory in cache_dir.glob(_ACQUISITION_PREFIX + "*"):
        try:
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        except (FileNotFoundError, NotADirectoryError):
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            continue
        try:
            shutil.rmtree(directory, ignore_errors=True)
            removed += 1
        finally:
            os.close(fd)
    return removed


def _release_directory(directory: Path, lock: int) -> None:
    try:
        shutil.rmtree(directory, ignore_errors=True)
    finally:
        os.close(lock)


class AcquiredImage:
    """A stable image pathname owned until close, independent of cache eviction."""

    def __init__(self, cache_path: Path) -> None:
        cache_path = cache_path.absolute()
        self.cache_path = cache_path
        remove_orphaned_acquisitions(cache_path.parent)
        directory, lock = _locked_directory(cache_path.parent)
        self.path = directory / cache_path.name
        self._release = weakref.finalize(self, _release_directory, directory, lock)

    def close(self) -> None:
        self._release()

    def __enter__(self) -> "AcquiredImage":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


def _link_cached(cache_path: Path, private_path: Path) -> bool:
    try:
        os.link(cache_path, private_path)
    except FileNotFoundError:
        return False
    return True


def _publish(private_path: Path, cache_path: Path) -> None:
    publication = private_path.with_name(private_path.name + ".publish")
    os.link(private_path, publication)
    try:
        os.replace(publication, cache_path)
    finally:
        publication.unlink(missing_ok=True)


class ReleaseContainerDownloader:
    """Download containers from release PR URLs"""

    def __init__(self, cache_dir: str = None):
        self.cache_dir = cache_dir or os.path.join(
            os.path.expanduser("~"), ".cache", "neurocontainers"
        )
        os.makedirs(self.cache_dir, exist_ok=True)

        # Prefer S3 because build-app treats S3 as the release-critical upload.
        # Nectar is a best-effort mirror and may lag behind an updated S3 object.
        self.base_urls = [
            (
                "AWS S3",
                "https://neurocontainers.s3.us-east-2.amazonaws.com",
            ),
            (
                "Nectar Object Storage",
                "https://object-store.rc.nectar.org.au/v1/AUTH_dead991e1fa847e3afcca2d3a7041f5d/neurodesk",
            ),
        ]

    def download_from_release(
        self,
        name: str,
        version: str,
        build_date: Optional[str],
        *,
        image_basename: Optional[str] = None,
        use_cache: bool = True,
    ) -> Optional[AcquiredImage]:
        """Download and retain a release image until the returned resource closes."""
        if not build_date:
            print(
                "Release metadata did not include a build date; "
                "cannot download container"
            )
            return None

        # The primary format for release containers includes the build date:
        # {base_url}/{name}_{version}_{build_date}.simg
        filenames = []
        image_basename = self.normalise_image_basename(image_basename)
        if image_basename:
            filenames.append(self.release_filename(image_basename, build_date))
        filenames.append(f"{name}_{version}_{build_date}.simg")
        filenames = list(dict.fromkeys(filenames))

        for filename in filenames:
            if Path(filename).name != filename or filename in {"", ".", ".."}:
                raise ValueError(f"unsafe release container filename: {filename!r}")
            cache_root = Path(self.cache_dir).resolve()
            candidate_path = (Path(self.cache_dir) / filename).resolve()
            if not candidate_path.is_relative_to(cache_root):
                raise ValueError(
                    f"release container path escapes cache dir: {filename!r}"
                )
            image = AcquiredImage(Path(self.cache_dir) / filename)
            retained = False
            try:
                if use_cache and _link_cached(image.cache_path, image.path):
                    print(f"Using cached container: {image.cache_path}")
                    retained = True
                    return image
                for source_name, base_url in self.base_urls:
                    url = f"{base_url}/{filename}"
                    print(f"Attempting to download from {source_name}: {url}")
                    try:
                        urllib.request.urlretrieve(
                            url,
                            str(image.path),
                            reporthook=self._download_progress_reporter(filename),
                        )
                        _publish(image.path, image.cache_path)
                        print(f"Successfully downloaded: {image.cache_path}")
                        retained = True
                        return image
                    except Exception as exc:
                        image.path.unlink(missing_ok=True)
                        print(f"Failed to download from {source_name} ({url}): {exc}")
            finally:
                if not retained:
                    image.close()
        return None

    def _download_progress_reporter(
        self, filename: str
    ) -> Callable[[int, int, int], None]:
        """Return a urlretrieve hook that reports coarse download progress."""
        state = {"total_size": None, "next_percent": 10}

        def report(block_count: int, block_size: int, total_size: int) -> None:
            if total_size > 0 and state["total_size"] is None:
                state["total_size"] = total_size
                print(f"Download size for {filename}: {self._format_size(total_size)}")

            if total_size <= 0 or block_count <= 0:
                return

            downloaded = min(block_count * block_size, total_size)
            percent = int(downloaded * 100 / total_size)
            if percent < state["next_percent"] and downloaded < total_size:
                return

            print(
                f"Download progress for {filename}: {percent}% "
                f"({self._format_size(downloaded)} / {self._format_size(total_size)})"
            )
            while state["next_percent"] <= percent:
                state["next_percent"] += 10

        return report

    @staticmethod
    def _format_size(size_bytes: int) -> str:
        size = float(size_bytes)
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if size < 1024 or unit == "TB":
                return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
            size /= 1024
        return f"{size_bytes} B"

    normalise_image_basename = staticmethod(normalise_image_basename)
    release_filename = staticmethod(release_filename)

    def extract_release_metadata(
        self, release_file: Optional[str]
    ) -> tuple[Optional[str], Optional[str]]:
        """Read once; unusable metadata leaves acquisition to its normal fallback."""
        if release_file:
            try:
                return read_release_metadata(Path(release_file))
            except (ReleaseArtifactError, ValueError):
                # Includes invalid UTF-8 and malformed image URLs.
                pass
        return None, None

    def extract_image_basename_from_release(self, release_file: str) -> Optional[str]:
        """Compatibility helper for the release test runner."""
        return self.extract_release_metadata(release_file)[1]

    def cleanup_downloaded_container(
        self, container_path: str, verbose: bool = False
    ) -> bool:
        """Remove a downloaded container file from cache"""
        if not container_path or not os.path.exists(container_path):
            return False

        # Only remove files from our cache directory to avoid accidents
        cache_path = Path(self.cache_dir).resolve()
        container_abs_path = Path(container_path).resolve()

        if not container_abs_path.is_relative_to(cache_path):
            if verbose:
                print(f"Skipping cleanup: {container_path} is not in cache directory")
            return False

        try:
            os.remove(container_path)
            if verbose:
                print(f"Cleaned up downloaded container: {container_path}")
            return True
        except Exception as e:
            if verbose:
                print(f"Failed to cleanup container {container_path}: {e}")
            return False

    def cleanup_all_cache(self, verbose: bool = False) -> int:
        """Remove all downloaded containers from cache directory"""
        if not os.path.exists(self.cache_dir):
            if verbose:
                print("Cache directory does not exist")
            return 0

        removed_count = 0
        try:
            for filename in os.listdir(self.cache_dir):
                if filename.endswith((".sif", ".simg")):
                    file_path = os.path.join(self.cache_dir, filename)
                    try:
                        os.remove(file_path)
                        removed_count += 1
                        if verbose:
                            print(f"Removed cached container: {filename}")
                    except Exception as e:
                        if verbose:
                            print(f"Failed to remove {filename}: {e}")
        except Exception as e:
            if verbose:
                print(f"Failed to list cache directory: {e}")

        orphaned = remove_orphaned_acquisitions(Path(self.cache_dir))
        if verbose:
            print(f"Cleaned up {removed_count} cached container(s)")
            print(f"Removed {orphaned} orphaned acquisition directory(ies)")
        return removed_count


class DockerToSimgConverter:
    """Convert a registry Docker image to a local SIMG via docker save."""

    def __init__(
        self,
        cache_dir: str = None,
        converter_source: str = "builder/docker-save-to-simg.go",
    ):
        self.cache_dir = cache_dir or os.path.join(
            os.path.expanduser("~"), ".cache", "neurocontainers"
        )
        self.converter_source = converter_source
        self.binary_path = os.path.join(self.cache_dir, "docker-save-to-simg")
        os.makedirs(self.cache_dir, exist_ok=True)

    def _resolve_converter_source(self) -> str:
        source = Path(self.converter_source).expanduser()
        if source.is_file():
            return str(source)

        repo_relative = Path(__file__).resolve().parent.parent / self.converter_source
        if repo_relative.is_file():
            return str(repo_relative)

        raise FileNotFoundError(
            f"docker-save-to-simg source not found at {self.converter_source}"
        )

    def _ensure_binary(self, directory: Path, verbose: bool = False) -> Path:
        source = self._resolve_converter_source()
        binary = directory / "docker-save-to-simg"
        if _link_cached(Path(self.binary_path), binary):
            if binary.stat().st_mtime >= os.path.getmtime(source):
                return binary
            binary.unlink()

        if shutil.which("go") is None:
            raise RuntimeError("Go is required to build docker-save-to-simg")
        cmd = [
            "go",
            "build",
            "-trimpath",
            "-ldflags=-s -w",
            "-o",
            str(binary),
            source,
        ]
        env = os.environ.copy()
        env["CGO_ENABLED"] = "0"
        if verbose:
            print(f"Building docker-save-to-simg from {source}")
        subprocess.run(cmd, check=True, env=env)
        if binary.stat().st_size == 0:
            raise RuntimeError("Built docker-save-to-simg binary is empty")
        _publish(binary, Path(self.binary_path))
        return binary

    def convert(
        self,
        image_ref: str,
        output_name: str,
        verbose: bool = False,
    ) -> AcquiredImage:
        if shutil.which("docker") is None:
            raise RuntimeError("Docker is required to pull and save images")

        image = AcquiredImage(Path(self.cache_dir) / output_name)
        try:
            binary = self._ensure_binary(image.path.parent, verbose=verbose)
            if _link_cached(image.cache_path, image.path):
                stat = image.path.stat()
                if stat.st_size > 0 and stat.st_mtime >= os.path.getmtime(binary):
                    if verbose:
                        print(
                            f"Using cached docker-converted container: {image.cache_path}"
                        )
                    return image
                image.path.unlink()

            print(f"Pulling Docker image: {image_ref}")
            subprocess.run(["docker", "pull", image_ref], check=True)
            print(f"Converting Docker image to SIMG: {image.cache_path}")
            self._convert_stream(image_ref, binary, image.path)
            if image.path.stat().st_size == 0:
                raise RuntimeError("Docker image conversion produced an empty image")
            _publish(image.path, image.cache_path)
            return image
        except BaseException:
            image.close()
            raise

    @staticmethod
    def _convert_stream(image_ref: str, binary: Path, output: Path) -> None:
        save_proc = subprocess.Popen(
            ["docker", "save", image_ref], stdout=subprocess.PIPE
        )
        convert_proc = None
        try:
            convert_proc = subprocess.Popen(
                [str(binary), "-", str(output)], stdin=save_proc.stdout
            )
            save_proc.stdout.close()
            converter_status = convert_proc.wait()
            if converter_status != 0:
                DockerToSimgConverter._stop_process(save_proc)
            save_status = save_proc.wait()
            if converter_status != 0 or save_status != 0:
                raise RuntimeError(
                    "Docker image conversion failed "
                    f"(docker save={save_status}, converter={converter_status})"
                )
        finally:
            if save_proc.stdout is not None:
                save_proc.stdout.close()
            for process in (convert_proc, save_proc):
                if process is not None:
                    DockerToSimgConverter._stop_process(process)

    @staticmethod
    def _stop_process(process: subprocess.Popen) -> None:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
        process.wait()


def build_release_docker_image_ref(
    name: str,
    version: str,
    image_tag: str,
    docker_registry: str = "neurodesk",
) -> str:
    """Return the release Docker image ref for a NeuroContainers build."""

    image_name = f"{name}_{version}".lower()
    registry_namespace = docker_registry.strip().strip("/") or "neurodesk"
    if "://" in registry_namespace:
        parsed = urllib.parse.urlsplit(registry_namespace)
        if parsed.scheme != "https":
            raise RuntimeError("Docker registry URLs must use https")
        registry_namespace = f"{parsed.netloc}{parsed.path}".strip("/")

    registry_parts = registry_namespace.split("/")
    if registry_parts[0].lower() in {"ghcr.io", "docker.io"}:
        registry_path = registry_namespace
    else:
        registry_path = f"ghcr.io/{registry_namespace}"

    return f"{registry_path}/{image_name}:{image_tag}"


def build_release_docker_image_ref_candidates(
    name: str,
    version: str,
    build_date: str,
    docker_registry: str = "neurodesk",
) -> List[str]:
    """Return candidate release Docker refs, most-specific first."""

    tags = [build_date]
    if build_date != "latest":
        tags.append("latest")

    candidates: List[str] = []
    for tag in tags:
        ref = build_release_docker_image_ref(
            name,
            version,
            tag,
            docker_registry=docker_registry,
        )
        if ref not in candidates:
            candidates.append(ref)
    return candidates


class ContainerTester:
    """Main container testing orchestrator"""

    def __init__(self):
        self.runtimes = [DockerRuntime(), ApptainerRuntime()]
        self.cvmfs = CVMFSContainerLocator()
        self.release_downloader = ReleaseContainerDownloader()
        self.docker_to_simg = DockerToSimgConverter(
            cache_dir=self.release_downloader.cache_dir
        )
        self.test_extractor = None
        self.selected_runtime = None
        self._acquired_images: list[AcquiredImage] = []

    def select_runtime(self, preferred: str = None) -> ContainerRuntime:
        """Select the best available container runtime"""
        if preferred:
            for runtime in self.runtimes:
                # Handle both "apptainer" and "singularity" for ApptainerRuntime
                runtime_names = [runtime.name]
                if runtime.name == "apptainer":
                    runtime_names.append("singularity")

                if preferred.lower() in runtime_names and runtime.is_available():
                    self.selected_runtime = runtime
                    self.test_extractor = TestDefinitionExtractor(runtime)
                    return runtime

        # Auto-select first available runtime
        for runtime in self.runtimes:
            if runtime.is_available():
                self.selected_runtime = runtime
                self.test_extractor = TestDefinitionExtractor(runtime)
                return runtime

        raise RuntimeError("No container runtime available")

    def find_container(
        self, name: str, version: str, location: str = "auto", release_file: str = None
    ) -> Optional[str]:
        """Find a container across different locations"""
        if location == "auto" or location == "cvmfs":
            if self.cvmfs.is_available():
                cvmfs_path = self.cvmfs.find_container(name, version)
                if cvmfs_path:
                    return cvmfs_path

        if location == "auto" or location == "local":
            # Check for local .sif/.simg files
            local_paths = [
                f"{name}_{version}.sif",
                f"{name}_{version}.simg",
                f"sifs/{name}_{version}.sif",
                f"sifs/{name}_{version}.simg",
                f"./{name}_{version}.sif",
                f"./{name}_{version}.simg",
            ]

            for path in local_paths:
                if os.path.exists(path):
                    return os.path.abspath(path)

        if location == "auto" or location == "release":
            # Invalid metadata preserves the existing no-download/runtime fallback.
            build_date, image_basename = (
                self.release_downloader.extract_release_metadata(release_file)
            )

            image = self.release_downloader.download_from_release(
                name,
                version,
                build_date,
                image_basename=image_basename,
            )
            if image:
                self._acquired_images.append(image)
                return str(image.path)

        if location == "auto" or location == "docker":
            if (
                self.selected_runtime is not None
                and self.selected_runtime.name != "docker"
            ):
                return None
            # For Docker, the container reference is the tag
            return f"{name}:{version}"

        return None

    def convert_docker_image_to_simg(
        self,
        name: str,
        version: str,
        *,
        release_file: str = None,
        docker_registry: str = "neurodesk",
        converter_source: str = None,
        verbose: bool = False,
    ) -> str:
        build_date, _ = self.release_downloader.extract_release_metadata(release_file)

        if not build_date:
            raise RuntimeError(
                "Docker-to-SIMG conversion requires release metadata with a build date"
            )

        image_refs = build_release_docker_image_ref_candidates(
            name,
            version,
            build_date,
            docker_registry=docker_registry,
        )

        if converter_source:
            self.docker_to_simg.converter_source = converter_source

        output_name = f"{name}_{version}_{build_date}.docker.simg"
        errors: List[str] = []
        for image_ref in image_refs:
            try:
                image = self.docker_to_simg.convert(
                    image_ref,
                    output_name,
                    verbose=verbose,
                )
                break
            except Exception as exc:
                errors.append(f"{image_ref}: {exc}")
        else:
            raise RuntimeError("; ".join(errors))

        self._acquired_images.append(image)
        return str(image.path)

    def run_test_suite(
        self,
        container_ref: str,
        test_config: Dict[str, Any],
        gpu: bool = False,
        verbose: bool = False,
    ) -> Dict[str, Any]:
        """Run a complete test suite on a container"""
        results = {
            "container": container_ref,
            "runtime": self.selected_runtime.name,
            "total_tests": len(test_config.get("tests", [])),
            "passed": 0,
            "failed": 0,
            "skipped": 0,
            "test_results": [],
        }

        for test in test_config.get("tests", []):
            test_result = self._run_single_test(container_ref, test, gpu, verbose)
            results["test_results"].append(test_result)

            if test_result["status"] == "passed":
                results["passed"] += 1
            elif test_result["status"] == "failed":
                results["failed"] += 1
            else:
                results["skipped"] += 1

        return results

    def _run_single_test(
        self,
        container_ref: str,
        test: Dict[str, Any],
        gpu: bool = False,
        verbose: bool = False,
    ) -> Dict[str, Any]:
        """Run a single test on a container"""
        test_name = test.get("name", "Unnamed Test")

        if verbose:
            print(f"Running test: {test_name}")

        result = {
            "name": test_name,
            "status": "skipped",
            "stdout": "",
            "stderr": "",
            "return_code": -1,
        }

        # Handle manual tests
        if test.get("manual", False):
            result["status"] = "skipped"
            result["stderr"] = "Manual test - skipped in automated run"
            return result

        # Handle builtin tests
        if "builtin" in test:
            return self._run_builtin_test(container_ref, test, gpu, verbose)

        # Handle script tests
        if "script" in test:
            script = test["script"]
            if isinstance(script, list):
                script = " && ".join(script)

            # Create test volume and handle prep steps if needed
            volumes = []
            volume_name = None

            # Only create volumes for Docker runtime if prep steps exist
            if "prep" in test and self.selected_runtime.name == "docker":
                volume_name = self._create_test_volume(container_ref)
                volumes = [{"host": volume_name, "container": "/test"}]

                # Run prep steps
                for prep in test["prep"]:
                    self._run_prep_step(prep, volume_name, verbose)

            try:
                proc_result = self.selected_runtime.run_test(
                    container_ref, script, volumes, gpu
                )

                result["stdout"] = proc_result.stdout
                result["stderr"] = proc_result.stderr
                result["return_code"] = proc_result.returncode
                result["status"] = "passed" if proc_result.returncode == 0 else "failed"

            except Exception as e:
                result["stderr"] = str(e)
                result["status"] = "failed"
            finally:
                # Clean up test volume
                if volume_name:
                    self._cleanup_test_volume(volume_name)

        return result

    def _create_test_volume(self, container_ref: str) -> str:
        """Create a Docker test volume"""
        if self.selected_runtime.name != "docker":
            return None

        # Generate volume name from container reference
        cleaned_ref = container_ref.replace(":", "-").replace("/", "-")
        volume_name = f"neurocontainer-test-{cleaned_ref}"

        # Remove existing volume if it exists
        try:
            subprocess.run(
                ["docker", "volume", "rm", volume_name],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        except Exception:
            pass

        # Create new volume
        subprocess.run(
            ["docker", "volume", "create", volume_name],
            stdout=subprocess.DEVNULL,
            check=True,
        )

        return volume_name

    def _cleanup_test_volume(self, volume_name: str):
        """Clean up a Docker test volume"""
        if self.selected_runtime.name != "docker" or not volume_name:
            return

        try:
            subprocess.run(
                ["docker", "volume", "rm", volume_name],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        except Exception:
            pass

    def _run_prep_step(
        self, prep: Dict[str, Any], volume_name: str, verbose: bool = False
    ):
        """Run a test preparation step"""
        if self.selected_runtime.name != "docker":
            return

        name = prep.get("name")
        image = prep.get("image")
        script = prep.get("script")

        if not name or not image or not script:
            raise ValueError("Prep step must have name, image, and script")

        if verbose:
            print(f"Running prep step: {name}")

        cmd = [
            "docker",
            "run",
            "--rm",
            "-v",
            f"{volume_name}:/test",
            image,
            "bash",
            "-c",
            f"set -ex\ncd /test\n{script}",
        ]

        subprocess.run(cmd, check=True)

    _ALLOWED_BUILTIN_TESTS = frozenset({"test_deploy.sh"})

    def _run_builtin_test(
        self,
        container_ref: str,
        test: Dict[str, Any],
        gpu: bool = False,
        verbose: bool = False,
    ) -> Dict[str, Any]:
        """Run a builtin test (like test_deploy.sh)"""
        builtin_name = str(test["builtin"])

        if (
            builtin_name not in self._ALLOWED_BUILTIN_TESTS
            or Path(builtin_name).name != builtin_name
        ):
            return {
                "name": test.get("name", builtin_name),
                "status": "failed",
                "stdout": "",
                "stderr": f"Disallowed builtin test: {builtin_name}",
                "return_code": -1,
            }

        if verbose:
            print(f"Running builtin test: {builtin_name}")

        # Find builtin test script strictly within workflows/
        workflows_dir = Path(__file__).resolve().parent
        script_path = (workflows_dir / builtin_name).resolve()
        if not script_path.is_relative_to(workflows_dir) or not script_path.is_file():
            return {
                "name": test.get("name", builtin_name),
                "status": "failed",
                "stdout": "",
                "stderr": f"Builtin test {builtin_name} not found",
                "return_code": -1,
            }

        # Read the builtin test script
        script_content = script_path.read_text()

        try:
            proc_result = self.selected_runtime.run_test(
                container_ref, script_content, [], gpu, clean_env=True
            )

            return {
                "name": test.get("name", builtin_name),
                "status": "passed" if proc_result.returncode == 0 else "failed",
                "stdout": proc_result.stdout,
                "stderr": proc_result.stderr,
                "return_code": proc_result.returncode,
            }
        except Exception as e:
            return {
                "name": test.get("name", builtin_name),
                "status": "failed",
                "stdout": "",
                "stderr": str(e),
                "return_code": -1,
            }

    def cleanup_downloaded_containers(self, verbose: bool = False) -> bool:
        """Evict shared cache names while retained images remain readable."""
        success = True
        for cache_path in {image.cache_path for image in self._acquired_images}:
            removed = self.release_downloader.cleanup_downloaded_container(
                str(cache_path), verbose
            )
            success = (removed or not cache_path.exists()) and success
        return success

    def close(self) -> None:
        for image in self._acquired_images:
            image.close()
        self._acquired_images.clear()

    def cleanup_all_cached_containers(self, verbose: bool = False) -> int:
        """Clean up all cached containers"""
        return self.release_downloader.cleanup_all_cache(verbose)

    def __enter__(self):
        """Context manager entry"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with automatic cleanup"""
        self.close()


def main():
    parser = argparse.ArgumentParser(
        description="Portable Container Testing Tool for NeuroContainers",
        epilog="""
Examples:
  %(prog)s mycontainer:1.0 --cleanup                 # Test and cleanup downloaded container
  %(prog)s mycontainer:1.0 --auto-cleanup            # Test with automatic cleanup on exit
  %(prog)s --cleanup-all                             # Remove all cached containers
  %(prog)s --list-containers                         # List available containers in CVMFS
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "container", nargs="?", help="Container name:version or path to container file"
    )
    parser.add_argument(
        "--runtime",
        choices=["docker", "apptainer", "singularity"],
        help="Preferred container runtime",
    )
    parser.add_argument(
        "--location",
        choices=["auto", "cvmfs", "docker", "local"],
        default="auto",
        help="Where to find the container",
    )
    parser.add_argument("--test-config", help="Path to test configuration file (YAML)")
    parser.add_argument(
        "--gpu", action="store_true", help="Enable GPU support for tests"
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="Verbose output")
    parser.add_argument("--output", "-o", help="Output file for test results (JSON)")
    parser.add_argument(
        "--list-containers",
        action="store_true",
        help="List available containers in CVMFS",
    )
    parser.add_argument(
        "--release-file", help="Path to release JSON file for build date extraction"
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Remove downloaded container files after testing",
    )
    parser.add_argument(
        "--cleanup-all",
        action="store_true",
        help="Remove all cached container files and exit",
    )
    parser.add_argument(
        "--auto-cleanup",
        action="store_true",
        help="Automatically cleanup downloaded containers on exit (even if tests fail)",
    )
    parser.add_argument(
        "--docker-to-simg",
        action="store_true",
        help="Pull the release Docker image, convert it to SIMG, then test with Apptainer.",
    )
    parser.add_argument(
        "--docker-registry",
        default="neurodesk",
        help="Registry namespace for docker-to-simg images (default: neurodesk).",
    )
    parser.add_argument(
        "--docker-save-to-simg",
        default="builder/docker-save-to-simg.go",
        help="Path to docker-save-to-simg Go source used by --docker-to-simg.",
    )

    args = parser.parse_args()

    tester = ContainerTester()

    # Handle cleanup-all option and exit early
    if args.cleanup_all:
        count = tester.cleanup_all_cached_containers(args.verbose)
        print(f"Cleaned up {count} cached container file(s)")
        return

    with tester:
        try:
            return run_tests(args, tester)
        finally:
            if args.cleanup or args.auto_cleanup:
                tester.cleanup_downloaded_containers(args.verbose)


def run_tests(args, tester):
    """Run the actual tests - separated to work with context manager"""
    # List containers if requested
    if args.list_containers:
        if tester.cvmfs.is_available():
            containers = tester.cvmfs.list_containers()
            for container in containers:
                print(
                    f"{container['name']}:{container['version']} -> {container['path']}"
                )
        else:
            print("CVMFS not available")
        return

    # Select runtime
    try:
        runtime = tester.select_runtime(args.runtime)
        if args.verbose:
            print(f"Using container runtime: {runtime.name}")
    except RuntimeError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)

    if args.docker_to_simg and runtime.name != "apptainer":
        print(
            "Error: --docker-to-simg must be tested with Apptainer/Singularity",
            file=sys.stderr,
        )
        sys.exit(1)

    # Parse container reference if provided
    if args.container:
        # Check if it's a file path
        if (
            os.path.exists(args.container)
            or args.container.startswith("/")
            or args.container.startswith("./")
        ):
            # It's a file path, use it directly
            container_ref = args.container
            name = (
                os.path.basename(args.container).split("_")[0]
                if "_" in os.path.basename(args.container)
                else "unknown"
            )
            version = "latest"
        elif ":" in args.container and not args.container.endswith((".sif", ".simg")):
            # It's a name:version format
            name, version = args.container.split(":", 1)
            container_ref = None  # Will be found later
        else:
            # Assume it's a name without version
            name = args.container
            version = "latest"
            container_ref = None  # Will be found later
    else:
        if not args.list_containers:
            print(
                "Error: Container argument required unless using --list-containers",
                file=sys.stderr,
            )
            sys.exit(1)
        name = version = None
        container_ref = None

    # Find container (skip if just listing and if not already found)
    if not args.list_containers:
        if container_ref is None:
            if args.docker_to_simg:
                container_ref = tester.convert_docker_image_to_simg(
                    name,
                    version,
                    release_file=args.release_file,
                    docker_registry=args.docker_registry,
                    converter_source=args.docker_save_to_simg,
                    verbose=args.verbose,
                )
            else:
                container_ref = tester.find_container(
                    name, version, args.location, args.release_file
                )
        if not container_ref:
            print(f"Error: Container {name}:{version} not found", file=sys.stderr)
            sys.exit(1)

    if not args.list_containers:
        if args.verbose:
            print(f"Found container: {container_ref}")

        # Load test configuration
        test_config = None
        if args.test_config:
            test_config = tester.test_extractor.extract_from_file(args.test_config)
        else:
            # Try to extract from container
            test_config = tester.test_extractor.extract_from_container(container_ref)

        if not test_config or not test_config.get("tests"):
            if args.verbose:
                print("No test configuration found; falling back to builtin test suite")

            inferred_name = name or "unknown"
            inferred_version = version or "unknown"

            # Derive a name from the container reference if possible
            if (inferred_name == "unknown" or not inferred_name) and container_ref:
                base_name = os.path.basename(container_ref)
                inferred_name = os.path.splitext(base_name)[0] or "unknown"

            test_config = tester.test_extractor.default_test_config(
                inferred_name, inferred_version
            )

        if args.verbose:
            print(f"Found {len(test_config['tests'])} tests")

        results = tester.run_test_suite(
            container_ref, test_config, args.gpu, args.verbose
        )

    if not args.list_containers:
        # Output results
        if args.output:
            with open(args.output, "w") as f:
                json.dump(results, f, indent=2)

        # Print summary
        print(f"\nTest Results for {container_ref}:")
        print(f"  Total: {results['total_tests']}")
        print(f"  Passed: {results['passed']}")
        print(f"  Failed: {results['failed']}")
        print(f"  Skipped: {results['skipped']}")

        if args.verbose:
            print("\nDetailed Results:")
            for test_result in results["test_results"]:
                status_icon = (
                    "✓"
                    if test_result["status"] == "passed"
                    else "✗"
                    if test_result["status"] == "failed"
                    else "⊝"
                )
                print(f"  {status_icon} {test_result['name']}: {test_result['status']}")
                if test_result["status"] == "failed" and test_result["stderr"]:
                    print(f"    Error: {test_result['stderr']}")

        # Exit with error code if any tests failed
        sys.exit(1 if results["failed"] > 0 else 0)


if __name__ == "__main__":
    main()
