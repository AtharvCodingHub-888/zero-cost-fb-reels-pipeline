# Porch USA — ₹0/Month Local AI Facebook Reels Automation

A fully self-hosted, ₹0/month Windows automation pipeline that generates **10-second, 9:16 vertical** animal porch comedy Reels using **Gemini Free Tier API** + **Google Flow (`Omni 1.2 Flash`, 720p, single output `x1`)**, strips watermarks locally, and publishes automatically to Facebook Reels via **Meta Graph API v27.0** on a US-peak schedule.

---

## Architecture Diagram

```mermaid
flowchart LR
    A["n8n Schedule Trigger<br/>12:30 AM · 3:30 AM · 7:30 AM IST"] --> B["Gemini Free Tier API<br/>(gemini-3.5-flash-lite)"]
    B --> C["Parse JSON<br/>video_prompt · caption · hashtags"]
    C --> D["FastAPI + Playwright Worker<br/>localhost:8000 (/run-video-pipeline)"]

    subgraph Local Browser & Media Worker
        D --> E["Google Flow (Chrome Persistent Profile)<br/>New Project → Video → Ingredients<br/>9:16 · Omni 1.2 Flash · 720p · 10s · x1"]
        E --> F["./output/raw/porch_usa_*.mp4"]
        F --> G{"Watermark Removal"}
        G -->|"Local CLI available"| H["@pilio/gemini-watermark-remover<br/>(gwr CLI)"]
        G -->|"CLI unavailable / fallback"| I["Chrome WebCodecs<br/>geminiwatermarkremover.io/video"]
        H --> J["./output/clean/porch_usa_*.mp4"]
        I --> J
    end

    J --> K["n8n: Read Clean MP4<br/>(/files/output/clean/*.mp4)"]
    K --> L["Meta Graph API v27.0<br/>1. Start → 2. Binary Upload → 3. Finish PUBLISHED"]
```

---

## Meta Reels 3-Step Upload Sequence

```mermaid
sequenceDiagram
    participant N8N as n8n (Docker)
    participant WK as FastAPI Worker (Windows)
    participant GF as Google Flow
    participant FB as Meta Graph API v27.0

    N8N->>WK: POST /run-video-pipeline {video_prompt}
    WK->>GF: Open /project/, set Video + Ingredients + 9:16 + Omni 1.2 Flash + 720p + x1 + 10s
    GF-->>WK: Download 720p Original MP4 → ./output/raw/
    WK->>WK: Strip watermark (CLI or WebCodecs) → ./output/clean/
    WK-->>N8N: {container_video_path, file_size_bytes, status: "ok"}
    N8N->>FB: Step 1: POST /{PAGE_ID}/video_reels (upload_phase=start)
    FB-->>N8N: {video_id, upload_url}
    N8N->>N8N: Read Clean MP4 binary from /files/output/clean/
    N8N->>FB: Step 2: POST rupload.facebook.com (OAuth token + binary MP4)
    N8N->>FB: Step 3: POST /{PAGE_ID}/video_reels (upload_phase=finish, PUBLISHED)
    FB-->>N8N: {success: true}
```

---

## How We Built It

| Layer | Technology | Why We Chose It |
| :--- | :--- | :--- |
| **Orchestrator** | Self-hosted **n8n Community Edition** (Docker) | ₹0 license cost, visual workflow execution, built-in cron scheduler (`Asia/Kolkata`), and native Docker volume sharing (`./output:/files/output`). |
| **Prompt & Copy AI** | **Google Gemini Developer API** (`gemini-3.5-flash-lite`) | Free tier with strict JSON `responseSchema` outputting `{ video_prompt, caption, hashtags }` tailored for US/Tier-1 animal porch comedy (`0–3s` hook, `3–7s` twist, `7–10s` punchline). |
| **Video Generation** | **Python + FastAPI + Async Playwright** (`worker/browser_worker.py`) | Google Flow has no free public API for `Omni 1.2 Flash`. Using a persistent Chrome profile keeps Google authentication intact while strictly enforcing **1 video (`x1`)**, **9:16**, **10 Sec**, and **720p** inside `/project/...` before downloading via the 3-dot card menu / direct download. |
| **Watermark Removal** | **`@pilio/gemini-watermark-remover`** CLI + Chrome WebCodecs fallback | Runs 100% locally via Reverse Alpha Blending (`gwr` / `gemini-watermark-remover` CLI first; falls back automatically to `https://geminiwatermarkremover.io/video` in Chrome if the CLI is absent). |
| **Publishing** | **Meta Graph API `v27.0`** (`/{PAGE_ID}/video_reels`) | Official free 3-step resumable Reels upload (`start` → `rupload.facebook.com` binary stream → `finish` with `PUBLISHED`), supported both inside n8n and via the worker's `--publish` / `/publish-reel` endpoints. |

---

## Project Structure

```text
porch-usa-reels/
├── docker-compose.yml                 # Self-hosted n8n (Asia/Kolkata, shared ./output volume)
├── .env.example                       # Environment template (copy to .env)
├── .gitignore                         # Ignores .env, venvs, chrome_profile/, output/, *.mp4
├── README.md
├── n8n/
│   └── porch_usa_reels_workflow.json  # Ready-to-import 8-node n8n workflow
└── worker/
    ├── browser_worker.py              # FastAPI server + Playwright Flow/Watermark worker + FB uploader
    └── requirements.txt               # fastapi, uvicorn, playwright, python-dotenv, requests
```

---

## Setup Guide (Windows)

### 1. Clone & Configure `.env`
```powershell
Copy-Item .env.example .env
notepad .env
```

Fill in:
- `GEMINI_API_KEY`: Free API key from [Google AI Studio](https://aistudio.google.com/apikey) (`GEMINI_MODEL=gemini-3.5-flash-lite`)
- `FB_PAGE_ID`: Your Facebook Page ID
- `FB_PAGE_ACCESS_TOKEN`: Permanent (**Expires: Never**) **Page Access Token** with `pages_show_list`, `pages_read_engagement`, and `pages_manage_posts` from [Meta Graph API Explorer](https://developers.facebook.com/tools/explorer/) / [Access Token Debugger](https://developers.facebook.com/tools/debug/accesstoken/)
- `CHROME_USER_DATA_DIR=./chrome_profile` *(dedicated persistent Chrome profile so it never locks your main browser)*

### 2. Install Worker Dependencies & Playwright
```powershell
python -m venv worker\myvenv
.\worker\myvenv\Scripts\Activate.ps1
pip install -r worker\requirements.txt
playwright install chromium
```

*(Optional — enables instant CLI watermark removal before falling back to browser WebCodecs):*
```powershell
npm install -g @pilio/gemini-watermark-remover
```

Verify your Facebook Page token before running:
```powershell
.\worker\myvenv\Scripts\python.exe worker\browser_worker.py --check-fb
```
Confirm `"is_page_token": true` and `"missing_required_permissions": []`.

### 3. Start n8n via Docker
Make sure **Docker Desktop** is running, then:
```powershell
docker compose up -d
```
*(Whenever you edit `.env`, reload Docker with `docker compose up -d --force-recreate`.)*

Open **http://localhost:5678** and create your local n8n account.

### 4. Import the n8n Workflow
1. In n8n, go to **+ Create Workflow** → **`⋮`** → **Import from File...**
2. Select [`n8n/porch_usa_reels_workflow.json`](n8n/porch_usa_reels_workflow.json).
3. Save the workflow.

---

## How to Run

### Daily Operation
1. **Terminal 1 (keep open):** Start the local Playwright/FastAPI worker from the repo root:
   ```powershell
   cd D:\porch-usa-reels
   .\worker\myvenv\Scripts\Activate.ps1
   uvicorn worker.browser_worker:app --host 0.0.0.0 --port 8000
   ```
   *(Make sure no other Chrome window is holding `./chrome_profile` before starting.)*
2. **Terminal 2 / Background:** Ensure Docker Desktop & n8n are running (`docker compose up -d`).
3. **Run manually or automatically:**
   - **Manual test:** Click **Execute workflow** in n8n. On the very first run, log into your Google account in the Chrome window that opens; the worker pauses automatically and resumes as soon as `/project/` loads.
   - **Automatic schedule:** Toggle the workflow **Active** in n8n to run daily at **12:30 AM, 3:30 AM, and 7:30 AM IST**.

### Useful Worker CLI & Endpoints
- Health check: `GET http://localhost:8000/health`
- Token check: `GET http://localhost:8000/check-fb-token` or `python worker\browser_worker.py --check-fb`
- Publish an already-cleaned video directly:
  ```powershell
  .\worker\myvenv\Scripts\python.exe worker\browser_worker.py --publish .\output\clean\<filename>.mp4 --caption "Your caption" --hashtags "#PorchUSA #FunnyAnimals"
  ```

---

## Security Notes
- Never commit `.env`, `chrome_profile/`, `worker/myvenv/`, or `output/` — all are excluded in [`.gitignore`](.gitignore).
- If you ever accidentally expose an API key or Meta token, rotate/revoke it immediately in Google AI Studio or Meta App Dashboard.
