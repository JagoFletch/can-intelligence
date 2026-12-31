# Experimental local AI

The 1 GB Pi is not a general-purpose LLM host. The first trial uses the official LiquidAI/LFM2.5-350M-GGUF QAD Q4_0 checkpoint. No cloud-provider settings change and there is no automatic escalation or automatic local inference at this stage.

## Preparation (parked, CAN disconnected)

Install a compatible ARM64 llama.cpp build, including any required shared libraries, from a pinned upstream revision. Verify the CLI supports LFM2.5 and the benchmark flags. Obtain the official LFM2.5-350M-QAD-Q4_0.gguf checkpoint from the model repository; verify the publisher's SHA-256 digest if available. Record the exact model revision, runtime version and SHA-256 of the installed files. Do not download or build automatically on the vehicle.

- Runtime: https://github.com/ggml-org/llama.cpp
- Model: https://huggingface.co/LiquidAI/LFM2.5-350M-GGUF

Install the runtime at /opt/can-local-ai/llama-cli and model at /opt/can-local-ai/model.gguf, root-owned and readable/executable by the dynamic service user. Install the benchmark script at /opt/can-local-ai/benchmark.py and the service file from deploy/systemd. Do not enable at boot.

Run:
```sh
sudo systemctl daemon-reload
sudo systemctl start --no-block can-local-ai-benchmark.service
sudo journalctl -u can-local-ai-benchmark.service -n 80 --no-pager
systemctl show can-local-ai-benchmark.service -p Result -p MemoryPeak -p CPUUsageNSec -p ExecMainStatus
```

To cancel: sudo systemctl stop can-local-ai-benchmark.service

The benchmark must pass all synthetic cases, respect its time and memory limits, and maintain core health before any integration. Exact JSON parsing can fail due to CLI output formatting; inspect bounded synthetic output, not real vehicle data. Verify systemd limits and IP filtering on the actual Pi; the service configuration alone is not proof of isolation.

## Hybrid design after benchmark

Use deterministic Go or Python operations wherever possible. Initially consider a small local model only for optional aggregate evidence classification. Do not let a local model invent decoder definitions, send CAN traffic, authorise tests, publish signals, or access credentials. Complex research, source interpretation and script generation remain with the explicitly configured cloud provider. Offline mode must not silently transmit data when connectivity returns.

A separate on-demand inference service with cancellation, memory and health guards is required before production integration. If the model cannot meet the benchmark within its resource limits, leave local inference unavailable. Never increase resource limits merely to make the benchmark pass.
