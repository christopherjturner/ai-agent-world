"""Standalone LoRA training & hot-swap inference worker for ai-agent-world Forge.

Run on a RunPod GPU Pod (RTX 3090/4090/L4) or Google Colab:
    FORGE_BASE_MODEL=Qwen/Qwen2.5-1.5B uvicorn server:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import json
import os
import shutil
import threading
import time
from pathlib import Path
from typing import Any, Literal

import torch
from fastapi import Depends, FastAPI, Header, HTTPException
from peft import LoraConfig, PeftModel, get_peft_model
from pydantic import BaseModel, Field
from transformers import (
    AutoModelForCausalLM,
    AutoTokenizer,
    Trainer,
    TrainerCallback,
    TrainingArguments,
)

BASE_MODEL = os.environ.get("FORGE_BASE_MODEL", "Qwen/Qwen2.5-1.5B")
ADAPTER_DIR = Path(os.environ.get("FORGE_ADAPTER_DIR", "/workspace/adapters"))
API_KEY = os.environ.get("FORGE_API_KEY", "").strip()
DTYPE_ENV = os.environ.get("FORGE_DTYPE", "auto").strip().lower()

CHATML_TEMPLATE = (
    "{% for message in messages %}"
    "{{'<|im_start|>' + message['role'] + '\n' + message['content'] + '<|im_end|>' + '\n'}}"
    "{% endfor %}"
    "{% if add_generation_prompt %}{{'<|im_start|>assistant\n'}}{% endif %}"
)

ADAPTER_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="ai-agent-world forge-worker")

_gpu_lock = threading.Lock()
_busy = False
_device = "cuda" if torch.cuda.is_available() else "cpu"
_tokenizer: Any = None
_model: Any = None
_loaded_adapters: set[str] = set()
_is_peft_wrapped = False


def _pick_dtype() -> torch.dtype:
    if DTYPE_ENV == "bf16":
        return torch.bfloat16
    if DTYPE_ENV == "fp16":
        return torch.float16
    if DTYPE_ENV == "fp32":
        return torch.float32
    if _device == "cuda":
        return torch.bfloat16 if torch.cuda.is_bf16_supported() else torch.float16
    return torch.float32


def _verify_auth(authorization: str | None = Header(default=None)) -> None:
    if not API_KEY:
        return
    expected = f"Bearer {API_KEY}"
    if authorization != expected:
        raise HTTPException(status_code=401, detail="unauthorized")


def _ensure_loaded() -> None:
    global _tokenizer, _model
    if _model is not None and _tokenizer is not None:
        return
    _tokenizer = AutoTokenizer.from_pretrained(BASE_MODEL, trust_remote_code=False)
    if not getattr(_tokenizer, "chat_template", None):
        _tokenizer.chat_template = CHATML_TEMPLATE
    if _tokenizer.pad_token is None:
        _tokenizer.pad_token = _tokenizer.eos_token
    dtype = _pick_dtype()
    _model = AutoModelForCausalLM.from_pretrained(
        BASE_MODEL,
        torch_dtype=dtype,
        device_map="auto" if _device == "cuda" else None,
        trust_remote_code=False,
    )
    if _device != "cuda":
        _model.to(_device)
    _model.eval()


def _adapter_path(ckpt_id: str) -> Path:
    return ADAPTER_DIR / ckpt_id


def _select_checkpoint(ckpt_id: str) -> None:
    global _model, _is_peft_wrapped
    _ensure_loaded()
    ckpt = (ckpt_id or "base").strip()
    if ckpt == "base" or ckpt == "":
        if _is_peft_wrapped:
            _model.disable_adapter_layers()
        return

    path = _adapter_path(ckpt)
    if not path.is_dir():
        raise HTTPException(status_code=404, detail=f"checkpoint {ckpt!r} not found")

    if not _is_peft_wrapped:
        _model = PeftModel.from_pretrained(_model, str(path), adapter_name=ckpt)
        _is_peft_wrapped = True
        _loaded_adapters.add(ckpt)
    else:
        _model.enable_adapter_layers()
        if ckpt not in _loaded_adapters:
            _model.load_adapter(str(path), adapter_name=ckpt)
            _loaded_adapters.add(ckpt)
        _model.set_adapter(ckpt)
    _model.eval()


def _stop_token_ids() -> list[int]:
    ids: list[int] = []
    if _tokenizer.eos_token_id is not None:
        ids.append(int(_tokenizer.eos_token_id))
    for tok in ("<|im_end|>", "<|endoftext|>"):
        tid = _tokenizer.convert_tokens_to_ids(tok)
        if isinstance(tid, int) and tid >= 0 and tid != _tokenizer.unk_token_id and tid not in ids:
            ids.append(tid)
    return ids


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str


class TrainingExample(BaseModel):
    messages: list[ChatMessage] | None = None
    text: str | None = None


class TrainRequest(BaseModel):
    checkpoint_id: str
    parent: str = "base"
    examples: list[TrainingExample]
    val_examples: list[TrainingExample] = Field(default_factory=list)
    epochs: int = Field(default=3, ge=1, le=10)
    learning_rate: float = Field(default=2e-4, gt=0, le=5e-3)
    lora_r: int = Field(default=16, ge=4, le=64)
    max_seq_len: int = Field(default=512, ge=64, le=2048)
    mask_prompt: bool = True


class ChatCompletionRequest(BaseModel):
    model: str = "base"
    messages: list[ChatMessage]
    temperature: float | None = Field(default=0.7, ge=0.0, le=2.0)
    max_tokens: int = Field(default=256, ge=1, le=1024)


class CompletionRequest(BaseModel):
    model: str = "base"
    prompt: str
    temperature: float | None = Field(default=0.7, ge=0.0, le=2.0)
    max_tokens: int = Field(default=128, ge=1, le=1024)


class BatchItem(BaseModel):
    mode: Literal["chat", "complete"] = "chat"
    messages: list[ChatMessage] | None = None
    prompt: str | None = None
    temperature: float | None = Field(default=0.7, ge=0.0, le=2.0)
    max_tokens: int = Field(default=256, ge=1, le=1024)


class BatchRequest(BaseModel):
    model: str = "base"
    items: list[BatchItem] = Field(min_length=1, max_length=64)


class _ListDataset(torch.utils.data.Dataset):
    def __init__(self, items: list[dict[str, torch.Tensor]]) -> None:
        self.items = items

    def __len__(self) -> int:
        return len(self.items)

    def __getitem__(self, idx: int) -> dict[str, torch.Tensor]:
        return self.items[idx]


class _LossRecorder(TrainerCallback):
    def __init__(self) -> None:
        self.history: list[float] = []
        self.eval_history: list[float] = []

    def on_log(self, args: Any, state: Any, control: Any, logs: dict[str, Any] | None = None, **kwargs: Any) -> None:
        if not logs:
            return
        if "loss" in logs:
            self.history.append(round(float(logs["loss"]), 4))
        if "eval_loss" in logs:
            self.eval_history.append(round(float(logs["eval_loss"]), 4))


def _format_example(ex: TrainingExample) -> str:
    if ex.text:
        return ex.text
    if ex.messages:
        return _tokenizer.apply_chat_template(
            [m.model_dump() for m in ex.messages],
            tokenize=False,
            add_generation_prompt=False,
        )
    return ""


def _encode_example(ex: TrainingExample, max_seq_len: int, mask_prompt: bool) -> dict[str, torch.Tensor] | None:
    if ex.messages and mask_prompt and any(m.role == "assistant" for m in ex.messages):
        msg_dicts = [m.model_dump() for m in ex.messages]
        full_text = _tokenizer.apply_chat_template(
            msg_dicts,
            tokenize=False,
            add_generation_prompt=False,
        )
        if not full_text.strip():
            return None
        full_ids = _tokenizer.encode(full_text, add_special_tokens=False)
        if len(full_ids) > max_seq_len:
            full_ids = full_ids[:max_seq_len]
        if not full_ids:
            return None

        labels = [-100] * len(full_ids)
        for i, m in enumerate(msg_dicts):
            if m["role"] != "assistant":
                continue
            prefix = _tokenizer.apply_chat_template(
                msg_dicts[:i],
                tokenize=False,
                add_generation_prompt=True,
            )
            upto = _tokenizer.apply_chat_template(
                msg_dicts[: i + 1],
                tokenize=False,
                add_generation_prompt=False,
            )
            start = len(_tokenizer.encode(prefix, add_special_tokens=False))
            end = min(len(_tokenizer.encode(upto, add_special_tokens=False)), len(full_ids))
            if start < end:
                labels[start:end] = full_ids[start:end]

        if all(x == -100 for x in labels):
            return None
        input_t = torch.tensor(full_ids, dtype=torch.long)
        return {
            "input_ids": input_t,
            "attention_mask": torch.ones_like(input_t),
            "labels": torch.tensor(labels, dtype=torch.long),
        }

    txt = _format_example(ex)
    if not txt.strip():
        return None
    tok = _tokenizer(
        txt,
        truncation=True,
        max_length=max_seq_len,
        padding=False,
        return_tensors="pt",
    )
    input_ids = tok["input_ids"][0]
    if input_ids.shape[0] == 0:
        return None
    return {
        "input_ids": input_ids,
        "attention_mask": tok["attention_mask"][0],
        "labels": input_ids.clone(),
    }


@app.on_event("startup")
def _startup() -> None:
    if os.environ.get("FORGE_PRELOAD", "1") == "1":
        _ensure_loaded()


@app.get("/health")
def health() -> dict[str, Any]:
    device_info = _device
    if torch.cuda.is_available():
        device_info = torch.cuda.get_device_name(0)
    return {
        "ok": True,
        "base_model": BASE_MODEL,
        "device": device_info,
        "busy": _busy,
        "adapters": sorted(_loaded_adapters),
    }


@app.get("/checkpoints", dependencies=[Depends(_verify_auth)])
def list_checkpoints() -> dict[str, Any]:
    items = ["base"]
    for p in sorted(ADAPTER_DIR.iterdir()):
        if p.is_dir() and (p / "adapter_config.json").exists():
            items.append(p.name)
    return {"checkpoints": items}


@app.post("/train", dependencies=[Depends(_verify_auth)])
def train(req: TrainRequest) -> dict[str, Any]:
    global _busy, _model, _is_peft_wrapped
    if not req.examples:
        raise HTTPException(status_code=400, detail="examples must not be empty")
    ckpt_id = req.checkpoint_id.strip().lower()
    if ckpt_id in ("", "base", "active"):
        raise HTTPException(status_code=400, detail="invalid checkpoint_id")

    start = time.time()
    with _gpu_lock:
        _busy = True
        try:
            _ensure_loaded()
            parent = (req.parent or "base").strip().lower()
            if parent != "base" and not _adapter_path(parent).is_dir():
                raise HTTPException(status_code=404, detail=f"parent checkpoint {parent!r} not found")

            encoded: list[dict[str, torch.Tensor]] = []
            for ex in req.examples:
                item = _encode_example(ex, req.max_seq_len, req.mask_prompt)
                if item is not None:
                    encoded.append(item)
            if not encoded:
                raise HTTPException(status_code=400, detail="no usable training examples after encoding/truncation")

            val_encoded: list[dict[str, torch.Tensor]] = []
            for ex in req.val_examples:
                item = _encode_example(ex, req.max_seq_len, req.mask_prompt)
                if item is not None:
                    val_encoded.append(item)

            out_dir = _adapter_path(ckpt_id)
            work_dir = ADAPTER_DIR / f".tmp-{ckpt_id}"
            if work_dir.exists():
                shutil.rmtree(work_dir)
            work_dir.mkdir(parents=True, exist_ok=True)

            # Build or load a fresh trainable adapter so parent lineage is clean.
            base_ref = _model.get_base_model() if _is_peft_wrapped else _model
            if parent != "base":
                train_model = PeftModel.from_pretrained(base_ref, str(_adapter_path(parent)), is_trainable=True)
            else:
                lora_cfg = LoraConfig(
                    r=req.lora_r,
                    lora_alpha=req.lora_r * 2,
                    lora_dropout=0.05,
                    target_modules=["q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj"],
                    bias="none",
                    task_type="CAUSAL_LM",
                )
                train_model = get_peft_model(base_ref, lora_cfg)

            def collate(batch: list[dict[str, torch.Tensor]]) -> dict[str, torch.Tensor]:
                max_len = max(len(x["input_ids"]) for x in batch)
                pad_id = _tokenizer.pad_token_id
                input_ids, attn, labels = [], [], []
                for x in batch:
                    pad_n = max_len - len(x["input_ids"])
                    input_ids.append(torch.nn.functional.pad(x["input_ids"], (0, pad_n), value=pad_id))
                    attn.append(torch.nn.functional.pad(x["attention_mask"], (0, pad_n), value=0))
                    labels.append(torch.nn.functional.pad(x["labels"], (0, pad_n), value=-100))
                return {
                    "input_ids": torch.stack(input_ids),
                    "attention_mask": torch.stack(attn),
                    "labels": torch.stack(labels),
                }

            recorder = _LossRecorder()
            use_bf16 = _device == "cuda" and torch.cuda.is_bf16_supported()
            use_fp16 = _device == "cuda" and not use_bf16
            targs = TrainingArguments(
                output_dir=str(work_dir),
                num_train_epochs=req.epochs,
                per_device_train_batch_size=1 if _device != "cuda" else 2,
                per_device_eval_batch_size=1 if _device != "cuda" else 2,
                gradient_accumulation_steps=2,
                learning_rate=req.learning_rate,
                logging_steps=1,
                save_strategy="no",
                eval_strategy="epoch" if val_encoded else "no",
                report_to=[],
                bf16=use_bf16,
                fp16=use_fp16,
                remove_unused_columns=False,
            )
            trainer = Trainer(
                model=train_model,
                args=targs,
                train_dataset=_ListDataset(encoded),
                eval_dataset=_ListDataset(val_encoded) if val_encoded else None,
                data_collator=collate,
                callbacks=[recorder],
            )
            trainer.train()

            if out_dir.exists():
                shutil.rmtree(out_dir)
            train_model.save_pretrained(str(out_dir))
            (out_dir / "lineage.json").write_text(json.dumps({
                "checkpoint_id": ckpt_id,
                "parent": parent,
                "base_model": BASE_MODEL,
                "examples": len(encoded),
                "val_examples": len(val_encoded),
                "mask_prompt": req.mask_prompt,
                "epochs": req.epochs,
                "learning_rate": req.learning_rate,
                "lora_r": req.lora_r,
            }, indent=2))
            shutil.rmtree(work_dir, ignore_errors=True)

            # Unload training wrapper cleanly and reload base reference for multi-adapter serving.
            _model = train_model.unload()
            _is_peft_wrapped = False
            _loaded_adapters.clear()
            _model.eval()
            if torch.cuda.is_available():
                torch.cuda.empty_cache()

            history = recorder.history or [0.0]
            result: dict[str, Any] = {
                "checkpoint_id": ckpt_id,
                "final_loss": history[-1],
                "loss_history": history,
                "duration_sec": round(time.time() - start, 2),
            }
            if recorder.eval_history:
                result["eval_loss"] = recorder.eval_history[-1]
                result["eval_loss_history"] = recorder.eval_history
            return result
        finally:
            _busy = False


def _generate_text(prompt_text: str, temperature: float | None, max_tokens: int) -> tuple[str, int, int, str]:
    inputs = _tokenizer(prompt_text, return_tensors="pt").to(_device)
    prompt_len = int(inputs["input_ids"].shape[1])
    stop_ids = _stop_token_ids()
    do_sample = temperature is None or temperature > 0.0
    gen_kwargs: dict[str, Any] = {
        "max_new_tokens": max_tokens,
        "do_sample": do_sample,
        "eos_token_id": stop_ids,
        "pad_token_id": _tokenizer.pad_token_id,
    }
    if do_sample:
        gen_kwargs["temperature"] = 0.7 if temperature is None else temperature
        gen_kwargs["top_p"] = 0.9

    with torch.no_grad():
        out = _model.generate(**inputs, **gen_kwargs)
    gen_ids = out[0][prompt_len:]
    text = _tokenizer.decode(gen_ids, skip_special_tokens=True)
    for stop_tok in ("<|im_end|>", "<|endoftext|>"):
        if stop_tok in text:
            text = text.split(stop_tok, 1)[0]
    comp_len = int(gen_ids.shape[0])
    finish = "length" if comp_len >= max_tokens else "stop"
    return text.strip(), prompt_len, comp_len, finish


@app.post("/v1/chat/completions", dependencies=[Depends(_verify_auth)])
def chat_completions(req: ChatCompletionRequest) -> dict[str, Any]:
    with _gpu_lock:
        _select_checkpoint(req.model)
        prompt_text = _tokenizer.apply_chat_template(
            [m.model_dump() for m in req.messages],
            tokenize=False,
            add_generation_prompt=True,
        )
        text, p_tok, c_tok, finish = _generate_text(prompt_text, req.temperature, req.max_tokens)
    return {
        "id": f"chatcmpl-{int(time.time() * 1000)}",
        "object": "chat.completion",
        "model": req.model,
        "choices": [{
            "index": 0,
            "finish_reason": finish,
            "message": {"role": "assistant", "content": text},
        }],
        "usage": {
            "prompt_tokens": p_tok,
            "completion_tokens": c_tok,
            "total_tokens": p_tok + c_tok,
        },
    }


@app.post("/v1/batch", dependencies=[Depends(_verify_auth)])
def batch_generate(req: BatchRequest) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    with _gpu_lock:
        _select_checkpoint(req.model)
        for item in req.items:
            if item.mode == "complete":
                if not item.prompt:
                    raise HTTPException(status_code=400, detail="complete batch item requires 'prompt'")
                prompt_text = item.prompt
            else:
                if not item.messages:
                    raise HTTPException(status_code=400, detail="chat batch item requires 'messages'")
                prompt_text = _tokenizer.apply_chat_template(
                    [m.model_dump() for m in item.messages],
                    tokenize=False,
                    add_generation_prompt=True,
                )
            text, p_tok, c_tok, finish = _generate_text(prompt_text, item.temperature, item.max_tokens)
            results.append({
                "output": text,
                "prompt_tokens": p_tok,
                "completion_tokens": c_tok,
                "finish_reason": finish,
            })
    return {
        "checkpoint": req.model,
        "results": results,
    }


@app.post("/v1/completions", dependencies=[Depends(_verify_auth)])
def completions(req: CompletionRequest) -> dict[str, Any]:
    with _gpu_lock:
        _select_checkpoint(req.model)
        text, p_tok, c_tok, finish = _generate_text(req.prompt, req.temperature, req.max_tokens)
    return {
        "id": f"cmpl-{int(time.time() * 1000)}",
        "object": "text_completion",
        "model": req.model,
        "choices": [{
            "index": 0,
            "text": text,
            "finish_reason": finish,
        }],
        "usage": {
            "prompt_tokens": p_tok,
            "completion_tokens": c_tok,
            "total_tokens": p_tok + c_tok,
        },
    }


@app.post("/v1/batch", dependencies=[Depends(_verify_auth)])
def batch_generate(req: BatchRequest) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    with _gpu_lock:
        _select_checkpoint(req.model)
        for item in req.items:
            if item.mode == "complete":
                if not item.prompt:
                    raise HTTPException(status_code=400, detail="complete batch item requires 'prompt'")
                prompt_text = item.prompt
            else:
                if not item.messages:
                    raise HTTPException(status_code=400, detail="chat batch item requires 'messages'")
                prompt_text = _tokenizer.apply_chat_template(
                    [m.model_dump() for m in item.messages],
                    tokenize=False,
                    add_generation_prompt=True,
                )
            text, p_tok, c_tok, finish = _generate_text(prompt_text, item.temperature, item.max_tokens)
            results.append({
                "output": text,
                "prompt_tokens": p_tok,
                "completion_tokens": c_tok,
                "finish_reason": finish,
            })
    return {
        "checkpoint": req.model,
        "results": results,
    }
