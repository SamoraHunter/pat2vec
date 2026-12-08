import os
import shutil
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
import requests


class MockPipeline:
    """Mock pipeline function that raises RuntimeError."""

    def __init__(self, real_pipeline):
        self._real_pipeline = real_pipeline

    def __call__(self, *args, **kwargs):
        msg = (
            "transformers.pipeline() is blocked during tests. "
            "Use use_GPT=False with dummy/faker data generation methods instead."
        )
        raise RuntimeError(msg)


_original_pipeline = None
_original_sentence_transformer_class = None


def _make_use_gpt_default_false(func):
    import inspect

    sig = inspect.signature(func)
    new_params = []
    for name, param in sig.parameters.items():
        if name == "use_GPT":
            param = param.replace(default=False)
        new_params.append(param)

    new_sig = sig.replace(parameters=new_params)

    def wrapper(*args, use_GPT=None, **kwargs):
        if use_GPT is None:
            use_GPT = False
        return func(*args, use_GPT=use_GPT, **kwargs)

    import functools

    wrapper = functools.update_wrapper(wrapper, func)
    wrapper.__signature__ = new_sig

    return wrapper


def is_huggingface_reachable():
    try:
        requests.get("https://huggingface.co", timeout=5)
        return True
    except Exception:
        return False


requires_huggingface = pytest.mark.skipif(
    not is_huggingface_reachable(),
    reason="HuggingFace is not reachable",
)


def _docker_ok() -> bool:
    """Check if Docker daemon is reachable.

    Returns True if Docker CLI exists AND docker info succeeds.
    Also checks alternate socket locations if the default fails.
    """
    env = os.environ.get("DOCKER_AVAILABLE")
    if env is not None:
        return env.lower() == "true"

    if not shutil.which("docker"):
        return False

    try:
        result = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0:
            return True

        for socket_path in (
            "/var/run/docker.sock",
            "/run/docker.sock",
            f"/run/user/{os.getuid()}/docker.sock",
        ):
            if os.path.exists(socket_path):
                env_copy = os.environ.copy()
                env_copy["DOCKER_HOST"] = f"unix://{socket_path}"
                result = subprocess.run(
                    ["docker", "info"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    env=env_copy,
                )
                if result.returncode == 0:
                    return True

        return False
    except (subprocess.TimeoutExpired, Exception):
        return False


requires_docker = pytest.mark.skipif(
    not _docker_ok(),
    reason="Docker daemon not reachable on this runner",
)


def pytest_configure(config):
    """Setup mocks to block transformers.pipeline() usage during tests."""
    global _original_pipeline

    try:
        import transformers

        if hasattr(transformers, "pipeline"):
            _original_pipeline = transformers.pipeline
            transformers.pipeline = MockPipeline(transformers.pipeline)
    except ImportError:
        pass

    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ["HF_TOKEN"] = ""
    os.environ["TRANSFORMERS_CACHE"] = "/tmp/hf_cache_test"
    os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"

    global _original_sentence_transformer_class
    try:
        import sentence_transformers

        def mock_constructor(*args, **kwargs):
            mock_model = __import__("unittest.mock").mock.MagicMock()

            def encode(texts, **kwargs):
                n_texts = len(texts) if isinstance(texts, list) else 1
                return np.array([[0.1] * 384 for _ in range(n_texts)], dtype=np.float32)

            mock_model.encode = encode
            return mock_model

        _original_sentence_transformer_class = sentence_transformers.SentenceTransformer
        sentence_transformers.SentenceTransformer = mock_constructor
    except ImportError:
        pass

    global _original_generate_epr_documents_data, _original_gds_generate_epr_documents_data

    from pat2vec.util import get_dummy_data_cohort_searcher as gds
    from pat2vec.util.dummy_data_generation import epr_documents as ed

    _original_generate_epr_documents_data = ed.generate_epr_documents_data
    ed.generate_epr_documents_data = _make_use_gpt_default_false(
        ed.generate_epr_documents_data,
    )

    _original_gds_generate_epr_documents_data = gds.generate_epr_documents_data
    gds.generate_epr_documents_data = _make_use_gpt_default_false(
        gds.generate_epr_documents_data,
    )


def pytest_unconfigure(config):
    """Clean up mocks when pytest ends."""
    _cleanup_test_artifacts_in_project_dir()
    _cleanup_test_artifacts()

    global _original_pipeline
    if _original_pipeline is not None:
        try:
            import transformers

            transformers.pipeline = _original_pipeline
        except ImportError:
            pass

    global _original_sentence_transformer_class
    if _original_sentence_transformer_class is not None:
        try:
            import sentence_transformers

            sentence_transformers.SentenceTransformer = (
                _original_sentence_transformer_class
            )
        except ImportError:
            pass

    global _original_generate_epr_documents_data, _original_gds_generate_epr_documents_data
    if (
        _original_generate_epr_documents_data
        and "pat2vec.util.dummy_data_generation.epr_documents" in sys.modules
    ):
        try:
            from pat2vec.util.dummy_data_generation import epr_documents as ed

            ed.generate_epr_documents_data = _original_generate_epr_documents_data
        except (ImportError, AttributeError):
            pass

    if (
        _original_gds_generate_epr_documents_data is not None
        and "pat2vec.util.get_dummy_data_cohort_searcher" in sys.modules
    ):
        try:
            from pat2vec.util import get_dummy_data_cohort_searcher as gds

            gds.generate_epr_documents_data = _original_gds_generate_epr_documents_data
        except (ImportError, AttributeError):
            pass


def _cleanup_test_artifacts():
    tmp_dir = Path("/tmp")
    for item in tmp_dir.iterdir():
        if item.name.endswith("_test_project") and item.is_dir():
            try:
                shutil.rmtree(item)
            except Exception:
                pass

    script_dir = Path(__file__).resolve().parent
    project_root = script_dir.parent

    for pattern in ["tmp/*_test_project", "test_files/tmp/*_test_project"]:
        for item in project_root.glob(pattern):
            if item.is_dir():
                try:
                    shutil.rmtree(item)
                except Exception:
                    pass

    for cred_pattern in [
        "test_elastic_credentials_*_get.py",
        "test_elastic_credentials.py",
    ]:
        for cred_file in project_root.glob(cred_pattern):
            try:
                os.remove(cred_file)
            except Exception:
                pass


def _cleanup_test_artifacts_in_project_dir():
    """Clean up test artifacts that may have been left in the project directory."""
    script_dir = Path(__file__).resolve().parent
    project_root = script_dir.parent

    for item in project_root.iterdir():
        if item.is_dir() and (
            item.name.endswith("_test_project") or item.name == "test_project"
        ):
            try:
                shutil.rmtree(item)
            except Exception:
                pass

    for cred_pattern in [
        "test_elastic_credentials_*_get.py",
        "test_elastic_credentials.py",
    ]:
        for cred_file in project_root.glob(cred_pattern):
            try:
                os.remove(cred_file)
            except Exception:
                pass


from pat2vec.util.docker_elastic import ElasticContainer


def _get_worker_port_offset() -> int:
    worker_id = os.environ.get("PYTEST_XDIST_WORKER")
    if worker_id:
        try:
            return int(worker_id.replace("gw", "").replace("w", ""))
        except (ValueError, AttributeError):
            pass

    parallel_worker = os.environ.get("PARALLEL_TEST_WORKER")
    if parallel_worker:
        try:
            return int(parallel_worker)
        except (ValueError, AttributeError):
            pass

    return 0


@pytest.fixture(scope="session")
def elastic_container(tmp_path_factory):
    if not _docker_ok():
        pytest.skip("Docker daemon not reachable on this runner")

    worker_offset = _get_worker_port_offset()
    container = ElasticContainer(port_offset=worker_offset)
    container.stop()

    if not container.start():
        pytest.fail(
            "Failed to start Elasticsearch container. Check Docker is running and sufficient resources available.",
        )

    host, username, password = container.get_credentials()

    cred_path = str(tmp_path_factory.mktemp("es_creds") / "test_elastic_credentials.py")
    with open(cred_path, "w") as f:
        f.write(
            f'username = "{username}"\n'
            f'password = "{password}"\n'
            f"api_key = None\n"
            f'hosts = ["{host}"]\n',
        )

    yield cred_path

    container.stop()
