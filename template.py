#!/usr/bin/env python3
"""
Scaffold the FastAPI app structure for Real Estate Broker System.
Run:
    python template.py
This will generate the `api/` folder with empty files.
"""

from pathlib import Path

ROOT = Path("api")

DIRS = [
    "src",
    "src/config",
    "src/api",
    "src/api/routes",
    "src/api/models",
    "src/services",
    "src/database",
    "src/utils",
    "src/core",
    "lambdas",
    "tests",
    "tests/test_api",
    "tests/test_services",
    "tests/test_database",
]

FILES = [
    # root
    "README.md",
    "Dockerfile",
    "requirements.txt",
    "requirements-dev.txt",
    # src
    "src/main.py",
    "src/config/__init__.py",
    "src/config/settings.py",
    "src/api/__init__.py",
    "src/api/deps.py",
    "src/api/routes/__init__.py",
    "src/api/routes/auth.py",
    "src/api/routes/clients.py",
    "src/api/routes/documents.py",
    "src/api/routes/statements.py",
    "src/api/routes/export.py",
    "src/api/models/__init__.py",
    "src/api/models/client.py",
    "src/api/models/document.py",
    "src/api/models/statement.py",
    "src/api/models/transaction.py",
    "src/services/__init__.py",
    "src/services/client_service.py",
    "src/services/document_service.py",
    "src/services/processing_service.py",
    "src/services/export_service.py",
    "src/database/__init__.py",
    "src/database/connection.py",
    "src/database/repository.py",
    "src/utils/__init__.py",
    "src/utils/logger.py",
    "src/utils/s3_client.py",
    "src/utils/sqs_client.py",
    "src/utils/auth.py",
    "src/core/__init__.py",
    "src/core/document_processor.py",
    "src/core/llm_extractor.py",
    "src/core/ocr_engine.py",
    "src/core/schema_manager.py",
    "src/core/validator.py",
    # lambdas
    "lambdas/api_handler.py",
    "lambdas/processor_handler.py",
    "lambdas/requirements_lambda.txt",
    # tests
    "tests/__init__.py",
    "tests/test_api/__init__.py",
    "tests/test_services/__init__.py",
    "tests/test_database/__init__.py",
]

def touch(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.touch()

def main():
    for d in DIRS:
        (ROOT / d).mkdir(parents=True, exist_ok=True)
    for f in FILES:
        touch(ROOT / f)
    print(f"Scaffolded FastAPI app at {ROOT.resolve()}")

if __name__ == "__main__":
    main()
