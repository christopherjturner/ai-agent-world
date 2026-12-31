FROM pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime

WORKDIR /app
COPY requirements.txt ./
RUN pip uninstall -y torchvision torchaudio || true \
    && pip install --no-cache-dir -r requirements.txt

COPY server.py ./

ENV FORGE_BASE_MODEL=Qwen/Qwen2.5-1.5B
ENV FORGE_ADAPTER_DIR=/workspace/adapters
ENV PYTHONUNBUFFERED=1

RUN python -c "import torch, transformers, peft, server"

EXPOSE 8000
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8000"]
