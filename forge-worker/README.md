# forge-worker

Standalone LoRA training + hot-swap inference worker for `ai-agent-world` Forge.
Defaults to **`Qwen/Qwen2.5-1.5B`** (with automatic ChatML template fallback for raw base models).

## Option 1: RunPod Serverless (Easiest to Manage)

Scales to `$0/hr` when idle and keeps adapters + cached model weights on a Network Volume.

1. Create a **10–20 GB RunPod Network Volume** (e.g. `forge-vol`).
2. Build & push the Serverless image from the repo root:
   ```bash
   docker build -f forge-worker/Dockerfile.runpod -t <docker-user>/forge-worker:latest .
   docker push <docker-user>/forge-worker:latest
   ```
3. Create a **RunPod Serverless Endpoint** using that image:
   - Attach `forge-vol` (mounted at `/runpod-volume`).
   - GPU: RTX 3090 / 4090 / L4 (16–24 GB VRAM is plenty for 1.5B LoRA).
   - Idle timeout: `60–120s` (keeps warm between back-to-back evals/training runs).
   - Env (optional): `FORGE_BASE_MODEL=Qwen/Qwen2.5-1.5B`.
4. Set `RUNPOD_API_KEY` in your shell and update `config.json`:
   ```json
   {
     "forge": {
       "enabled": true,
       "provider": "runpod",
       "runpod_endpoint_id": "<your-endpoint-id>",
       "api_key_env": "RUNPOD_API_KEY",
       "base_model": "Qwen/Qwen2.5-1.5B",
       "train_cost_usd": 0.02,
       "promote_min_level": "lead",
       "machine_slot": "spark"
     }
   }
   ```

### Optional Hybrid Mode (RunPod Serverless Train + Local `llama-server` Inference)

To keep chat/evals 100% local and free on CPU/iGPU while offloading training to RunPod Serverless, set `inference_url` to your local `llama-server`:

```json
{
  "forge": {
    "enabled": true,
    "provider": "runpod",
    "runpod_endpoint_id": "<your-endpoint-id>",
    "inference_url": "http://127.0.0.1:8081",
    "api_key_env": "RUNPOD_API_KEY",
    "base_model": "Qwen/Qwen2.5-1.5B",
    "train_cost_usd": 0.02,
    "promote_min_level": "lead",
    "machine_slot": "spark"
  }
}
```
If the training endpoint returns `gguf_base64`, Forge persists `<data_dir>/forge/adapters/<ckpt>.gguf` automatically.

## Option 2: RunPod GPU Pod (FastAPI HTTP)

1. Spin up a pod with an RTX 3090 / 4090 / L4 and expose HTTP port `8000`.
2. Build `Dockerfile` (or install `requirements.txt`) and run:
   ```bash
   export FORGE_BASE_MODEL=Qwen/Qwen2.5-1.5B
   export FORGE_ADAPTER_DIR=/workspace/adapters
   export FORGE_API_KEY="pick-a-secret"
   uvicorn server:app --host 0.0.0.0 --port 8000
   ```
3. Set `"provider": "remote"` and `"base_url": "https://<pod-id>-8000.proxy.runpod.net"` in `config.json`.

## Option 3: Local CPU Smoke Test

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install torch --index-url https://download.pytorch.org/whl/cpu
pip install fastapi "uvicorn[standard]" pydantic transformers peft accelerate safetensors
FORGE_BASE_MODEL=Qwen/Qwen2.5-0.5B FORGE_ADAPTER_DIR=./adapters uvicorn server:app --host 127.0.0.1 --port 8000
```
Point `config.json` at `"provider": "remote"`, `"base_url": "http://127.0.0.1:8000"`.
