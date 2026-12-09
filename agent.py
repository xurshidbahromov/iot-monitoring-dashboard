"""RAG-enabled AI Coding Agent adapted for the Real-Time IoT Monitoring Dashboard.

Supports:
- Building and querying a local RAG knowledge base (Ollama nomic-embed-text).
- Generating and iteratively repairing application code via Aider + local Ollama LLM.
- Running automated syntax, unit test, and Flask endpoint checks.
- Human-approved Git commit and push to trigger Jenkins CI/CD.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
PROJECT_VENV = PROJECT_ROOT / ".venv"

if __name__ == "__main__":
    venv_python = PROJECT_VENV / (
        "Scripts/python.exe" if os.name == "nt" else "bin/python"
    )
    if (
        venv_python.is_file()
        and Path(sys.prefix).resolve() != PROJECT_VENV.resolve()
    ):
        os.execv(
            str(venv_python),
            [str(venv_python), str(Path(__file__).resolve()), *sys.argv[1:]],
        )

import numpy as np
import requests
from bs4 import BeautifulSoup


# =============================================================================
# Configuration (Task 2 & Task 3)
# =============================================================================

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434")
EMBED_MODEL = os.environ.get("EMBED_MODEL", "nomic-embed-text")
CODING_MODEL = os.environ.get("CODING_MODEL", "ollama_chat/qwen2.5-coder:3b")

# MQTT broker connection parameters for the IoT application
MQTT_BROKER = os.environ.get("MQTT_BROKER", "192.168.232.253")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPICS = [
    "arduino/thermo",
    "arduino/distance",
    "arduino/knob",
    "arduino/movement",
    "arduino/buttons",
]

# Application source, test, and dependency files
APP_SOURCE_FILES = ["app.py", "mqtt_handler.py"]
TEST_FILES = ["test_app.py"]
DEPENDENCY_FILE = "requirements.txt"
REQUIRED_DEPENDENCIES = ["Flask", "paho-mqtt", "pytest"]

DATABASE = Path("knowledge.json")
CONTEXT = Path("rag_context.md")

CHUNK_SIZE = 1000
TOP_K = 4
MAX_ATTEMPTS = 3

# Technical documentation covering all 6 required Task 2 domains:
# 1. MQTT communication using Python (paho-mqtt)
# 2. Flask web application development
# 3. JSON data processing
# 4. Concurrent execution and thread safety
# 5. Real-time web-based data visualization (Fetch API & Server-Sent Events)
# 6. Automated software testing (pytest)
DOCUMENTATION = [
    "https://eclipse.dev/paho/files/paho.mqtt.python/html/client.html",
    "https://flask.palletsprojects.com/en/stable/quickstart/",
    "https://flask.palletsprojects.com/en/stable/testing/",
    "https://docs.python.org/3.12/library/json.html",
    "https://docs.python.org/3.12/library/threading.html",
    "https://developer.mozilla.org/en-US/docs/Web/API/Fetch_API/Using_Fetch",
    "https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events",
    "https://docs.pytest.org/en/stable/how-to/assert.html",
    "https://docs.pytest.org/en/stable/how-to/fixtures.html",
]

os.chdir(PROJECT_ROOT)
os.environ["OLLAMA_API_BASE"] = OLLAMA_URL


# =============================================================================
# Helper utilities
# =============================================================================

def find_aider_binary() -> str:
    """Locate the aider executable across PATH, project venv, or parent workspace venv."""
    candidates = [
        shutil.which("aider"),
        str(PROJECT_VENV / "bin" / "aider"),
        str(PROJECT_ROOT.parent.parent / ".venv" / "bin" / "aider"),
    ]
    for candidate in candidates:
        if candidate and Path(candidate).is_file():
            return candidate
    return "aider"


def verify_dependencies() -> tuple[bool, str]:
    """Ensure required dependencies are declared in requirements.txt."""
    req_path = Path(DEPENDENCY_FILE)
    if not req_path.is_file():
        return False, f"Missing {DEPENDENCY_FILE}"

    content = req_path.read_text(encoding="utf-8").lower()
    missing = [
        dep for dep in REQUIRED_DEPENDENCIES if dep.lower() not in content
    ]
    if missing:
        return False, f"Missing dependencies in {DEPENDENCY_FILE}: {', '.join(missing)}"
    return True, "All required dependencies are present."


# =============================================================================
# RAG: Embedding, Indexing & Retrieval
# =============================================================================

def embed(texts: list[str]) -> list[list[float]]:
    session = requests.Session()
    session.trust_env = False
    response = session.post(
        OLLAMA_URL + "/api/embed",
        json={
            "model": EMBED_MODEL,
            "input": texts,
            "truncate": True,
        },
        timeout=300,
    )
    if not response.ok:
        raise RuntimeError(
            f"Ollama embed error ({response.status_code}): {response.text}"
        )
    return response.json()["embeddings"]


def build_knowledge() -> None:
    records = []
    headers = {"User-Agent": "IoT-RAG-Coding-Agent/1.0"}

    for url in DOCUMENTATION:
        print("Downloading:", url)
        response = requests.get(url, headers=headers, timeout=60)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        for tag in soup.select("script, style, nav, header, footer"):
            tag.decompose()

        main = soup.find("main") or soup.body
        text = main.get_text(" ", strip=True)

        chunks = [
            text[i : i + CHUNK_SIZE]
            for i in range(0, len(text), CHUNK_SIZE - 200)
            if text[i : i + CHUNK_SIZE].strip()
        ]

        for start in range(0, len(chunks), 16):
            batch = chunks[start : start + 16]
            vectors = embed(["search_document: " + chunk for chunk in batch])

            for chunk, vector in zip(batch, vectors):
                records.append(
                    {
                        "source": url,
                        "text": chunk,
                        "embedding": vector,
                    }
                )

    DATABASE.write_text(json.dumps(records), encoding="utf-8")
    print(f"Indexed {len(records)} chunks from {len(DOCUMENTATION)} sources.")


def retrieve(task: str) -> list[dict]:
    records = json.loads(DATABASE.read_text(encoding="utf-8"))

    query = np.array(embed(["search_query: " + task])[0])
    vectors = np.array([record["embedding"] for record in records])

    scores = (vectors @ query) / (
        np.linalg.norm(vectors, axis=1) * np.linalg.norm(query) + 1e-12
    )

    indexes = np.argsort(scores)[-TOP_K:][::-1]

    sections = ["# Retrieved Technical Documentation"]
    retrieved_items = []

    for index in indexes:
        record = records[index]
        score = float(scores[index])
        print(f"Retrieved (score={score:.3f}): {record['source']}")
        retrieved_items.append(
            {"source": record["source"], "score": score, "text": record["text"]}
        )
        sections.append(
            f"Source: {record['source']}\n\n{record['text']}"
        )

    CONTEXT.write_text("\n\n---\n\n".join(sections), encoding="utf-8")
    return retrieved_items


# =============================================================================
# Shell Execution, Automated Testing & Code Generation
# =============================================================================

def run(command: list[str]) -> tuple[int, str]:
    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        errors="replace",
    )
    output = result.stdout + result.stderr
    if output.strip():
        print(output)
    return result.returncode, output


def test_project() -> tuple[int, str]:
    ok, dep_msg = verify_dependencies()
    if not ok:
        print(dep_msg)
        return 1, dep_msg

    files_to_compile = [f for f in [*APP_SOURCE_FILES, *TEST_FILES] if Path(f).is_file()]
    if files_to_compile:
        code, output = run([sys.executable, "-m", "py_compile", *files_to_compile])
        if code != 0:
            return code, output

    code, output = run([sys.executable, "-m", "pytest", "-q"])
    if code != 0:
        return code, output

    return run(
        [
            sys.executable,
            "-c",
            (
                "from app import create_app; "
                "client = create_app(start_mqtt=False).test_client(); "
                "assert client.get('/').status_code == 200; "
                "assert client.get('/api/sensors').status_code == 200"
            ),
        ]
    )


def build_development_prompt(task: str) -> str:
    topics_str = ", ".join(MQTT_TOPICS)
    return (
        f"{task}\n\n"
        "Project context:\n"
        f"- MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}\n"
        f"- MQTT Topics: {topics_str}\n"
        f"- Source files: {', '.join(APP_SOURCE_FILES)}\n"
        "- Use paho-mqtt with thread-safe state updates (threading.Lock).\n"
        "- Ensure the dashboard updates in real time without manual page reload.\n"
        "- Handle malformed MQTT payloads and temporary disconnects gracefully.\n"
        "- Use the retrieved documentation in rag_context.md as reference.\n"
        "- Preserve existing functionality and do not modify existing tests."
    )


def generate_code(prompt: str) -> int:
    aider_bin = find_aider_binary()
    cmd = [
        aider_bin,
        "--model",
        CODING_MODEL,
        "--edit-format",
        "whole",
        "--map-tokens",
        "0",
        "--no-analytics",
        "--no-auto-commits",
        "--no-dirty-commits",
        "--yes-always",
        "--read",
        str(CONTEXT),
    ]
    for test_file in TEST_FILES:
        if Path(test_file).is_file():
            cmd.extend(["--read", test_file])
    cmd.extend(["--message", prompt, *APP_SOURCE_FILES])
    return subprocess.run(cmd).returncode


# =============================================================================
# Main Agent Workflow
# =============================================================================

def main() -> None:
    if "--index" in sys.argv:
        build_knowledge()
        return

    if "--query" in sys.argv:
        idx = sys.argv.index("--query")
        query_text = " ".join(sys.argv[idx + 1 :]).strip()
        if not query_text:
            print("Usage: python agent.py --query <search text>")
            return
        if not DATABASE.exists():
            build_knowledge()
        retrieve(query_text)
        print(f"Saved retrieved context to {CONTEXT}")
        return

    code, status = run(
        [
            "git",
            "status",
            "--porcelain",
            "--",
            ".",
            ":(exclude)agent.py",
            ":(exclude)inspect_mqtt.py",
        ]
    )
    if code != 0 or status.strip():
        print("Start with a clean Git working tree.")
        return

    if not DATABASE.exists():
        build_knowledge()

    print("\nChecking existing project...")
    code, output = test_project()
    if code != 0:
        print("Fix existing errors before starting.")
        return

    task = input("\nEnter development task: ")
    if not task.strip():
        return

    print("\nRetrieving documentation...")
    retrieve(task)

    prompt = build_development_prompt(task)

    for attempt in range(1, MAX_ATTEMPTS + 1):
        print(f"\nAttempt {attempt}/{MAX_ATTEMPTS}")
        code = generate_code(prompt)
        if code != 0:
            print("Aider execution failed.")
            return

        code, output = test_project()
        if code == 0:
            print("\nAll automated checks passed.")
            break

        prompt = (
            build_development_prompt(task)
            + "\n\nCorrect the following errors:\n"
            + output[-4000:]
        )
    else:
        print("Maximum correction attempts reached.")
        print("Changes were not pushed to GitHub.")
        return

    run(["git", "diff", "--", *APP_SOURCE_FILES])

    code, changes = run(
        ["git", "status", "--porcelain", "--", *APP_SOURCE_FILES]
    )
    if code != 0 or not changes.strip():
        print("No changes to publish.")
        return

    answer = input("\nCommit and push changes to GitHub? (y/n): ")
    if answer.lower() != "y":
        print("Changes remain local.")
        return

    commands = [
        ["git", "add", *APP_SOURCE_FILES],
        ["git", "commit", "-m", "RAG agent: " + task],
        ["git", "push", "origin", "main"],
    ]
    for command in commands:
        code, output = run(command)
        if code != 0:
            print("Git operation failed.")
            return

    print("Code pushed successfully.")
    print("Jenkins will detect the repository update.")


if __name__ == "__main__":
    main()
