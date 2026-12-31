"""RunPod Serverless handler wrapping forge-worker/server.py.

Mount a 10-20 GB RunPod Network Volume at /runpod-volume so the base model
weights and LoRA adapters persist across serverless cold starts.
"""

from __future__ import annotations

import os
from typing import Any

import runpod
from fastapi import HTTPException

os.environ.setdefault("HF_HOME", "/runpod-volume/hf")
os.environ.setdefault("FORGE_ADAPTER_DIR", "/runpod-volume/adapters")
os.environ.setdefault("FORGE_PRELOAD", "0")

from server import (  # noqa: E402
    BatchRequest,
    ChatCompletionRequest,
    CompletionRequest,
    TrainRequest,
    batch_generate,
    chat_completions,
    completions,
    health,
    list_checkpoints,
    train,
)


def handler(job: dict[str, Any]) -> dict[str, Any]:
    inp = job.get("input") or {}
    op = str(inp.get("op", "health")).strip().lower()
    try:
        if op == "health":
            return health()
        if op == "checkpoints":
            return list_checkpoints()
        if op == "train":
            req = TrainRequest(**{k: v for k, v in inp.items() if k != "op"})
            return train(req)
        if op == "chat":
            req = ChatCompletionRequest(**{k: v for k, v in inp.items() if k != "op"})
            return chat_completions(req)
        if op == "complete":
            req = CompletionRequest(**{k: v for k, v in inp.items() if k != "op"})
            return completions(req)
        if op == "batch":
            req = BatchRequest(**{k: v for k, v in inp.items() if k != "op"})
            return batch_generate(req)
        return {"error": f"unknown op: {op!r}"}
    except HTTPException as exc:
        return {"error": str(exc.detail)}
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


if __name__ == "__main__":
    runpod.serverless.start({"handler": handler})
