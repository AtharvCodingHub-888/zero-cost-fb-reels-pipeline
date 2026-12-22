"""Porch USA Reels local automation worker.

Provides:
1. FastAPI server (`POST /run-video-pipeline`, `POST /publish-reel`, `GET /health`)
2. Playwright persistent-profile automation for Google Flow with strict enforcement of:
   - Model: Omni 1.2 Flash
   - Aspect Ratio: 9:16
   - Duration: 10 Sec (10s)
   - Resolution: 720p
   - Output Count: 1 single video only (x1)
3. Watermark removal via local `@pilio/gemini-watermark-remover` CLI (`gwr`) first,
   falling back to Playwright Chrome/Edge WebCodecs automation on
   https://geminiwatermarkremover.io/video.
4. Meta Graph API v27.0 3-step Facebook Reels uploader (`requests`).
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import logging
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Iterable, Optional

import requests
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from playwright.async_api import BrowserContext, Error as PlaywrightError, Locator, Page, Playwright, async_playwright
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("porch_usa_worker")


def _resolve_path(env_key: str, default_rel: str) -> Path:
    raw = os.getenv(env_key, default_rel).strip() or default_rel
    p = Path(raw)
    return p if p.is_absolute() else (BASE_DIR / p).resolve()


OUTPUT_DIR = _resolve_path("OUTPUT_DIR", "./output")
RAW_DIR = OUTPUT_DIR / "raw"
CLEAN_DIR = OUTPUT_DIR / "clean"
CHROME_USER_DATA_DIR = _resolve_path("CHROME_USER_DATA_DIR", "./chrome_profile")
CHROME_CHANNEL = os.getenv("CHROME_CHANNEL", "chrome").strip()
HEADLESS = os.getenv("HEADLESS", "false").strip().lower() in {"1", "true", "yes"}
GOOGLE_FLOW_URL = os.getenv("GOOGLE_FLOW_URL", "https://flow.google.com/").strip()
FLOW_MODEL_PATTERN = os.getenv("FLOW_MODEL_PATTERN", "").strip()
WATERMARK_REMOVER_URL = os.getenv(
    "WATERMARK_REMOVER_URL", "https://geminiwatermarkremover.io/video"
).strip()

MANUAL_INTERVENTION_TIMEOUT_SEC = int(os.getenv("MANUAL_INTERVENTION_TIMEOUT_SEC", "300"))
GENERATION_TIMEOUT_SEC = int(os.getenv("GENERATION_TIMEOUT_SEC", "300"))
WATERMARK_TIMEOUT_SEC = int(os.getenv("WATERMARK_TIMEOUT_SEC", "240"))

FB_GRAPH_BASE = "https://graph.facebook.com/v27.0"

RAW_DIR.mkdir(parents=True, exist_ok=True)
CLEAN_DIR.mkdir(parents=True, exist_ok=True)
CHROME_USER_DATA_DIR.mkdir(parents=True, exist_ok=True)
if not any(isinstance(h, logging.FileHandler) for h in logger.handlers):
    _fh = logging.FileHandler(OUTPUT_DIR / "worker.log", encoding="utf-8")
    _fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
    logger.addHandler(_fh)

app = FastAPI(title="Porch USA Reels Browser Worker", version="1.0.0")
_pipeline_lock = asyncio.Lock()


class VideoPipelineRequest(BaseModel):
    video_prompt: str = Field(..., min_length=10, description="Scene prompt for Google Flow")
    caption: str = Field(default="", description="Optional caption if publishing directly")
    hashtags: str = Field(default="", description="Optional hashtags if publishing directly")
    publish_directly: bool = Field(
        default=False,
        description="If true, also publish the clean MP4 to Facebook Reels via Meta Graph API.",
    )


class PublishReelRequest(BaseModel):
    video_path: str = Field(..., description="Local path to cleaned MP4 file")
    caption: str = Field(default="")
    hashtags: str = Field(default="")


async def _launch_persistent_browser(pw: Playwright) -> BrowserContext:
    """Launch Chrome/Chromium with a persistent profile and verify it stays alive."""
    launch_kwargs = {
        "user_data_dir": str(CHROME_USER_DATA_DIR),
        "headless": HEADLESS,
        "accept_downloads": True,
        "viewport": {"width": 1360, "height": 900},
        "args": [
            "--disable-blink-features=AutomationControlled",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-session-crashed-bubble",
        ],
    }

    channels_to_try: list[Optional[str]] = []
    if CHROME_CHANNEL:
        channels_to_try.append(CHROME_CHANNEL)
    if CHROME_CHANNEL != "msedge":
        channels_to_try.append("msedge")
    channels_to_try.append(None)  # Bundled Playwright Chromium fallback

    last_err: Optional[Exception] = None
    for channel in channels_to_try:
        ctx: Optional[BrowserContext] = None
        try:
            kwargs = dict(launch_kwargs)
            if channel:
                kwargs["channel"] = channel
            logger.info("Launching persistent browser (channel=%s, headless=%s)...", channel or "chromium", HEADLESS)
            ctx = await pw.chromium.launch_persistent_context(**kwargs)
            # Verify Chrome did not exit immediately (which happens if another window holds chrome_profile)
            await asyncio.sleep(1.2)
            open_pages = [p for p in ctx.pages if not p.is_closed()]
            test_page = open_pages[0] if open_pages else await ctx.new_page()
            await test_page.evaluate("1")
            return ctx
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            logger.warning("Browser launch failed for channel=%s: %s", channel or "chromium", exc)
            if ctx is not None:
                try:
                    await ctx.close()
                except Exception:  # noqa: BLE001
                    pass

    raise RuntimeError(
        f"Unable to keep persistent browser open ({last_err}). "
        f"Close any open Chrome window/process using '{CHROME_USER_DATA_DIR}' "
        "(or run `taskkill /F /IM chrome.exe /T` in PowerShell) and retry."
    )


async def _get_active_page(context: BrowserContext, current_page: Optional[Page] = None) -> Page:
    """Return a live, non-closed Page from context, switching to newest tab if tabs changed."""
    open_pages = [p for p in context.pages if not p.is_closed()]
    if open_pages:
        # Prefer any open tab already on flow.google.com/project/
        for p in reversed(open_pages):
            try:
                if "/project/" in p.url.lower():
                    return p
            except Exception:  # noqa: BLE001
                continue
        if current_page and not current_page.is_closed():
            # If a newer tab opened, switch to the latest tab
            if open_pages[-1] != current_page:
                return open_pages[-1]
            return current_page
        return open_pages[-1]
    return await context.new_page()


async def _safe_count(locator: Locator) -> int:
    """Safely return locator count without crashing on detached/closed frames."""
    try:
        return await locator.count()
    except PlaywrightError:
        return 0
    except Exception:  # noqa: BLE001
        return 0


async def _safe_is_visible(locator: Locator, timeout_ms: int = 400) -> bool:
    """Safely check visibility without crashing on detached/closed elements."""
    try:
        return await locator.is_visible(timeout=timeout_ms)
    except PlaywrightError:
        return False
    except Exception:  # noqa: BLE001
        return False


async def _first_visible(page: Page, selectors: Iterable[str], timeout_ms: int = 1200) -> Optional[Locator]:
    """Return the first visible locator matching any selector."""
    for sel in selectors:
        loc = page.locator(sel).first
        try:
            if await loc.is_visible(timeout=timeout_ms):
                return loc
        except Exception:  # noqa: BLE001
            continue
    return None


async def _has_captcha_or_login_gate(page: Page) -> bool:
    """Detect Google login redirect, Sign-In prompt, or interactive CAPTCHA challenge."""
    url = page.url.lower()
    if "accounts.google.com" in url or "/signin" in url:
        return True

    gate_selectors = [
        "iframe[src*='recaptcha']",
        "iframe[src*='turnstile']",
        "iframe[src*='hcaptcha']",
        "button:has-text('Sign in')",
        "a:has-text('Sign in')",
    ]
    for sel in gate_selectors:
        loc = page.locator(sel).first
        try:
            if await loc.is_visible(timeout=400):
                # "Create with Flow" might be a landing CTA before login/workspace
                return True
        except Exception:  # noqa: BLE001
            continue
    return False


async def _dismiss_promo_banners(page: Page) -> None:
    """Dismiss any Google Flow promo/announcement banners if visible."""
    try:
        dismiss_btns = page.get_by_role("button", name=re.compile(r"Dismiss", re.I))
        cnt = await dismiss_btns.count()
        for idx in range(cnt):
            btn = dismiss_btns.nth(idx)
            if await btn.is_visible(timeout=300):
                await btn.click()
                await page.wait_for_timeout(300)
                logger.info("Dismissed Google Flow promo banner.")
    except Exception:  # noqa: BLE001
        pass


async def _is_in_agent_sidebar(loc: Locator) -> bool:
    """Return True if locator lives inside the right-hand 'Untitled session' Flow Agent sidebar."""
    try:
        return bool(
            await loc.evaluate(
                """(el) => {
                    const rect = el.getBoundingClientRect();
                    const inRightPane = rect && rect.width > 0 && rect.left >= window.innerWidth * 0.58;
                    let p = el;
                    while (p) {
                        const t = p.innerText || '';
                        if (t.includes('Untitled session') && (
                            inRightPane ||
                            t.includes('A cozy cabin in the woods') ||
                            t.includes('Edit a video with Omni') ||
                            t.includes('stylized character portrait')
                        )) {
                            return p.tagName !== 'BODY' && p.tagName !== 'HTML';
                        }
                        p = p.parentElement;
                    }
                    return false;
                }"""
            )
        )
    except Exception:  # noqa: BLE001
        return False


async def _close_agent_sidebar_if_open(page: Page) -> None:
    """Collapse the right-hand 'Untitled session' Agent panel so the bottom-center composer bar is used."""
    agent_marker = page.get_by_text(re.compile(r"Untitled session", re.I)).first
    if not await _safe_is_visible(agent_marker, 300):
        return

    logger.info("Detected right-hand 'Untitled session' Agent panel; collapsing it to use bottom Video bar...")
    try:
        clicked = await page.evaluate(
            """() => {
                const header = Array.from(document.querySelectorAll('*')).find(
                    el => el.children.length === 0 && (el.textContent || '').trim() === 'Untitled session'
                );
                if (!header) return false;
                let row = header.parentElement;
                for (let i = 0; i < 4 && row; i++) {
                    const btns = Array.from(row.querySelectorAll('button')).filter(b => {
                        const r = b.getBoundingClientRect();
                        return r.width > 0 && r.height > 0 && r.x > window.innerWidth * 0.65;
                    });
                    if (btns.length >= 2) {
                        const explicit = btns.find(b => /close|collapse|hide|panel|sidebar/i.test(b.getAttribute('aria-label') || ''));
                        (explicit || btns[btns.length - 1]).click();
                        return true;
                    }
                    row = row.parentElement;
                }
                return false;
            }"""
        )
        if clicked:
            await asyncio.sleep(0.6)
            logger.info("Collapsed 'Untitled session' Agent panel.")
    except Exception as exc:  # noqa: BLE001
        logger.warning("Agent panel collapse attempt note: %s", exc)


async def _get_bottom_prompt_box(page: Page) -> Optional[Locator]:
    """Locate the bottom-center creation prompt bar, ignoring top search and right Agent sidebar."""
    vp = page.viewport_size or {"width": 1360, "height": 900}
    min_y = vp["height"] * 0.45
    max_x_canvas = vp["width"] * 0.72

    # 1. Check explicit placeholders ("What do you want to create?"), rejecting Agent sidebar
    explicit_loc = page.get_by_placeholder(re.compile(r"What do you want to create|Describe", re.I))
    exp_cnt = await _safe_count(explicit_loc)
    for idx in range(exp_cnt - 1, -1, -1):
        cand = explicit_loc.nth(idx)
        if not await _safe_is_visible(cand, 200):
            continue
        if await _is_in_agent_sidebar(cand):
            continue
        try:
            box = await cand.bounding_box()
            if box and box["y"] >= min_y and box["x"] < max_x_canvas:
                return cand
        except Exception:  # noqa: BLE001
            continue

    # 2. Fallback: find visible textarea / contenteditable in bottom-center canvas (never Agent sidebar)
    candidates = page.locator("textarea, [contenteditable='true'][role='textbox'], [contenteditable='true']")
    cnt = await _safe_count(candidates)
    best_canvas_loc: Optional[Locator] = None
    best_canvas_y = -1.0
    for idx in range(cnt):
        loc = candidates.nth(idx)
        if not await _safe_is_visible(loc, 150):
            continue
        if await _is_in_agent_sidebar(loc):
            continue
        try:
            ph = (await loc.get_attribute("placeholder") or "").lower()
            aria = (await loc.get_attribute("aria-label") or "").lower()
            if "search" in ph or "search" in aria:
                continue
            box = await loc.bounding_box()
            if not box or box["y"] < min_y:
                continue
            if box["x"] < max_x_canvas and box["y"] > best_canvas_y:
                best_canvas_y = box["y"]
                best_canvas_loc = loc
        except Exception:  # noqa: BLE001
            continue
    return best_canvas_loc


async def _find_bottom_pill_button(page: Page, pattern: re.Pattern[str]) -> Optional[Locator]:
    """Find a visible button in the bottom prompt bar area matching pattern."""
    vp = page.viewport_size or {"width": 1360, "height": 900}
    min_y = vp["height"] * 0.45

    btns = page.get_by_role("button", name=pattern)
    cnt = await _safe_count(btns)
    for idx in range(cnt - 1, -1, -1):
        btn = btns.nth(idx)
        if not await _safe_is_visible(btn, 200) or await _is_in_agent_sidebar(btn):
            continue
        try:
            box = await btn.bounding_box()
            if box and box["y"] >= min_y:
                return btn
        except Exception:  # noqa: BLE001
            continue
    return None


async def _ensure_flow_workspace_ready(context: BrowserContext, page: Page) -> Page:
    """Open Google Flow, enter a New Project (/project/...), and wait for the bottom prompt bar."""
    deadline = time.monotonic() + MANUAL_INTERVENTION_TIMEOUT_SEC
    notified = False
    entered_new_project = False

    while time.monotonic() < deadline:
        page = await _get_active_page(context, page)
        url_lower = page.url.lower()

        if "accounts.google.com" not in url_lower:
            await _dismiss_promo_banners(page)

            # Always create/enter a New Project (/project/...) instead of staying on home/search screen
            if not entered_new_project and "/project/" not in url_lower:
                new_proj = page.get_by_role("button", name=re.compile(r"New project|Create project", re.I))
                try:
                    if await _safe_count(new_proj) > 0 and await _safe_is_visible(new_proj.first, 700):
                        logger.info("Clicking 'New project' to enter Google Flow project editor...")
                        await new_proj.first.click()
                        await asyncio.sleep(1.5)
                        page = await _get_active_page(context, page)

                        menu_new = page.get_by_role("menuitem", name=re.compile(r"New project|Create project", re.I))
                        if await _safe_count(menu_new) > 0 and await _safe_is_visible(menu_new.first, 800):
                            await menu_new.first.click()
                            await asyncio.sleep(1.5)
                            page = await _get_active_page(context, page)
                        entered_new_project = True
                    else:
                        proj_tab = page.get_by_role("tab", name=re.compile(r"Projects", re.I))
                        if await _safe_count(proj_tab) > 0 and await _safe_is_visible(proj_tab.first, 700):
                            logger.info("Switching to 'Projects' tab...")
                            await proj_tab.first.click()
                            await asyncio.sleep(1.0)
                            page = await _get_active_page(context, page)
                            new_proj_btn = page.get_by_role(
                                "button", name=re.compile(r"New project|Create project|\+", re.I)
                            )
                            if await _safe_count(new_proj_btn) > 0 and await _safe_is_visible(new_proj_btn.first, 800):
                                await new_proj_btn.first.click()
                                await asyncio.sleep(1.5)
                                page = await _get_active_page(context, page)
                                entered_new_project = True
                except Exception as exc:  # noqa: BLE001
                    logger.warning("New project navigation attempt note: %s", exc)

                landing_cta = await _first_visible(
                    page,
                    [
                        "button:has-text('Create with Flow')",
                        "a:has-text('Create with Flow')",
                    ],
                    timeout_ms=500,
                )
                if landing_cta:
                    logger.info("Clicking Google Flow landing CTA...")
                    try:
                        await landing_cta.click()
                        await asyncio.sleep(1.5)
                        page = await _get_active_page(context, page)
                    except Exception:  # noqa: BLE001
                        pass

        page = await _get_active_page(context, page)
        if "/project/" in page.url.lower() and not await _has_captcha_or_login_gate(page):
            await _close_agent_sidebar_if_open(page)
            # Wait briefly for bottom-center prompt bar to settle after sidebar closes
            for _ in range(4):
                bottom_box = await _get_bottom_prompt_box(page)
                if bottom_box:
                    return page
                await asyncio.sleep(0.5)

            # Fallback: if no bottom-center box appeared, check any non-search prompt box on screen
            fallback_box = page.get_by_placeholder(re.compile(r"What do you want to create", re.I)).last
            if await _safe_count(fallback_box) > 0 and await _safe_is_visible(fallback_box, 400):
                logger.warning("Using visible 'What do you want to create?' prompt box fallback.")
                return page

            if not notified:
                await _dump_flow_ui_diagnostics(page, "Waiting for bottom prompt box in /project/")

        if not notified:
            logger.warning(
                "\n========================================================================\n"
                "[MANUAL ACTION REQUIRED] Waiting for Google Flow New Project (/project/).\n"
                "If login or CAPTCHA appears in Chrome, complete it in the open window.\n"
                "Waiting up to %d seconds; automation will resume automatically...\n"
                "========================================================================",
                MANUAL_INTERVENTION_TIMEOUT_SEC,
            )
            notified = True

        await asyncio.sleep(1.5)

    raise TimeoutError(
        f"Timed out after {MANUAL_INTERVENTION_TIMEOUT_SEC}s waiting for Google Flow /project/ workspace."
    )


async def _dump_flow_ui_diagnostics(page: Page, reason: str) -> str:
    """Capture visible interactive UI labels and a debug screenshot when Flow selectors fail."""
    debug_shot = OUTPUT_DIR / f"flow_debug_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
    try:
        await page.screenshot(path=str(debug_shot), full_page=False)
    except Exception:  # noqa: BLE001
        pass

    controls: list[str] = []
    try:
        raw_controls = await page.evaluate(
            """() => {
                const els = document.querySelectorAll(
                    'button, [role="combobox"], [role="tab"], [role="slider"], [role="radio"], [role="option"], select, input[type="range"], input[type="number"]'
                );
                const out = [];
                for (const el of els) {
                    const rect = el.getBoundingClientRect();
                    if (rect.width === 0 || rect.height === 0) continue;
                    const text = (el.innerText || el.value || '').replace(/\\s+/g, ' ').trim();
                    const aria = el.getAttribute('aria-label') || '';
                    const role = el.getAttribute('role') || el.tagName.toLowerCase();
                    const haspopup = el.getAttribute('aria-haspopup') || '';
                    if (text || aria) {
                        out.push(`${role}[label="${aria}" popup="${haspopup}"]: "${text.slice(0, 60)}"`);
                    }
                }
                return out.slice(0, 40);
            }"""
        )
        controls = list(raw_controls or [])
    except Exception:  # noqa: BLE001
        pass

    summary = "; ".join(controls[:20]) if controls else "(no visible controls captured)"
    logger.error(
        "Google Flow diagnostics [%s] | URL=%s | screenshot=%s | visible_controls=%s",
        reason,
        page.url,
        debug_shot,
        summary,
    )
    return summary


async def _ensure_video_mode_selected(page: Page) -> None:
    """Ensure Video generation mode is selected inside the New Project workspace."""
    # Case 1: Explicit ARIA tabs (e.g. Video / Video generation tab)
    video_tabs = page.locator("[role='tab']").filter(
        has_text=re.compile(r"^\s*(?:Text\s+to\s+|Create\s+)?Video(?:\s+generation|s)?\s*$", re.I)
    )
    count = await video_tabs.count()
    for idx in range(count):
        tab = video_tabs.nth(idx)
        try:
            if await tab.is_visible(timeout=500):
                if await tab.get_attribute("aria-selected") == "false":
                    await tab.click()
                    await page.wait_for_timeout(700)
                    logger.info("Switched Google Flow tab to Video generation.")
                return
        except Exception:  # noqa: BLE001
            continue

    # Case 2: Mode dropdown currently showing "Image" / "Frames" instead of Video
    mode_btn = await _first_visible(
        page,
        [
            "button[aria-haspopup]:has-text('Create Image')",
            "button[aria-haspopup]:has-text('Text to Image')",
            "button[aria-haspopup]:has-text('Image')",
            "[role='combobox']:has-text('Image')",
        ],
        timeout_ms=600,
    )
    if mode_btn:
        try:
            await mode_btn.click()
            await page.wait_for_timeout(400)
            video_opt = await _first_visible(
                page,
                [
                    "[role='option']:has-text('Text to Video')",
                    "[role='menuitem']:has-text('Text to Video')",
                    "[role='option']:has-text('Video')",
                    "[role='menuitem']:has-text('Video')",
                ],
                timeout_ms=1000,
            )
            if video_opt:
                await video_opt.click()
                await page.wait_for_timeout(700)
                logger.info("Switched Google Flow mode dropdown to Video.")
                return
            await page.keyboard.press("Escape")
        except Exception:  # noqa: BLE001
            pass

    # Case 3: Inside a blank New Project, click "Video generation" / "Create Video" button if prompt isn't open
    video_btn = page.get_by_role("button", name=re.compile(r"Video generation|Create Video", re.I))
    try:
        if await video_btn.count() > 0 and await video_btn.first.is_visible(timeout=500):
            await video_btn.first.click()
            await page.wait_for_timeout(800)
            logger.info("Selected Video generation mode in New Project.")
    except Exception:  # noqa: BLE001
        pass


async def _open_settings_panel_if_needed(page: Page) -> None:
    """Open Google Flow settings/controls popover if generation options are collapsed."""
    # If settings pills/controls are already visible, do not toggle them closed.
    already_open = await _first_visible(
        page,
        [
            "text=/Outputs\\s*per\\s*prompt/i",
            "text=/Aspect\\s*Ratio/i",
            "[role='dialog'] [role='combobox']",
        ],
        timeout_ms=400,
    )
    if already_open:
        return

    trigger_selectors = [
        "button[aria-label*='Settings' i]",
        "button[aria-label*='More options' i]",
        "button[aria-label*='Tune' i]",
        "button[aria-label*='Options' i]",
        "button[aria-label*='Parameter' i]",
        "button:has-text('Settings')",
        "button:has-text('More options')",
        "button:has(span:text-is('tune'))",
        "button:has(i:text-is('tune'))",
        "button:has(mat-icon:text-is('tune'))",
        "button:has(span:text-is('more_vert'))",
        # Compact settings summary pill on newer Flow composer bar
        "button[aria-haspopup='dialog']",
        "button:has-text('16:9')",
        "button:has-text('9:16')",
        "button:has-text('x2')",
        "button:has-text('x4')",
    ]
    btn = await _first_visible(page, trigger_selectors, timeout_ms=900)
    if btn:
        try:
            expanded = await btn.get_attribute("aria-expanded")
            if expanded != "true":
                await btn.click()
                await page.wait_for_timeout(600)
                logger.info("Opened Google Flow settings/controls popover.")
        except Exception:  # noqa: BLE001
            pass


async def _is_setting_already_active(page: Page, regex_list: list[re.Pattern[str]]) -> bool:
    """Check if a visible chip/button/combobox/select already reflects the desired setting."""
    selectors = [
        "button",
        "[role='combobox']",
        "[role='radio'][aria-checked='true']",
        "[role='tab'][aria-selected='true']",
        "[aria-pressed='true']",
    ]
    for sel in selectors:
        loc = page.locator(sel)
        try:
            cnt = min(await loc.count(), 40)
            for i in range(cnt):
                item = loc.nth(i)
                if not await item.is_visible(timeout=100):
                    continue
                txt = (await item.inner_text()).strip()
                aria = (await item.get_attribute("aria-label")) or ""
                if any(rx.search(txt) or (aria and rx.search(aria)) for rx in regex_list):
                    # If it is a radio/tab/button with explicit false state, it's NOT active yet.
                    for attr in ("aria-checked", "aria-selected", "aria-pressed"):
                        if await item.get_attribute(attr) == "false":
                            return False
                    return True
        except Exception:  # noqa: BLE001
            continue
    return False


async def _click_matching_option(
    page: Page,
    patterns: list[str],
    setting_label: str,
    trigger_selectors: Optional[list[str]] = None,
    allow_already_active_text: bool = False,
    required: bool = True,
) -> bool:
    """Select and verify an option on Google Flow before generation."""
    regex_list = [re.compile(p, re.IGNORECASE) for p in patterns]

    async def _find_and_select(prefer_overlay: bool = False) -> bool:
        containers: list[Locator] = []
        if prefer_overlay:
            for overlay_sel in (
                "[role='listbox']",
                "[role='menu']",
                "[role='dialog']",
                "[data-radix-popper-content-wrapper]",
            ):
                ov = page.locator(overlay_sel).last
                try:
                    if await ov.is_visible(timeout=250):
                        containers.append(ov)
                except Exception:  # noqa: BLE001
                    continue

        roots: list[Locator | Page] = [*containers, page] if containers else [page]
        candidate_roles = ("option", "menuitem", "menuitemradio", "radio", "button", "tab")

        for root in roots:
            for role in candidate_roles:
                for rx in regex_list:
                    loc = root.get_by_role(role, name=rx)
                    try:
                        cnt = min(await loc.count(), 10)
                        for idx in range(cnt):
                            item = loc.nth(idx)
                            if not await item.is_visible(timeout=250):
                                continue
                            aria_checked = await item.get_attribute("aria-checked")
                            aria_selected = await item.get_attribute("aria-selected")
                            aria_pressed = await item.get_attribute("aria-pressed")
                            if "true" in (aria_checked, aria_selected, aria_pressed):
                                logger.info("Flow setting [%s] already active.", setting_label)
                                return True
                            # Do not click a closed combobox/menu trigger thinking it's the option itself
                            if role == "button" and await item.get_attribute("aria-haspopup") in {"menu", "listbox"}:
                                continue
                            await item.click()
                            await page.wait_for_timeout(450)
                            logger.info("Selected Flow setting [%s] via role=%s.", setting_label, role)
                            return True
                    except Exception:  # noqa: BLE001
                        continue

            for rx in regex_list:
                text_loc = root.get_by_text(rx)
                try:
                    cnt = min(await text_loc.count(), 10)
                    for idx in range(cnt):
                        item = text_loc.nth(idx)
                        if not await item.is_visible(timeout=250):
                            continue
                        await item.click()
                        await page.wait_for_timeout(450)
                        logger.info("Selected Flow setting [%s] via text match.", setting_label)
                        return True
                except Exception:  # noqa: BLE001
                    continue
        return False

    async def _try_triggers(selectors: list[str]) -> bool:
        for sel in selectors:
            loc = page.locator(sel)
            try:
                cnt = min(await loc.count(), 8)
            except Exception:  # noqa: BLE001
                continue
            for idx in range(cnt):
                trigger = loc.nth(idx)
                try:
                    if not await trigger.is_visible(timeout=350):
                        continue
                    await trigger.click()
                    await page.wait_for_timeout(450)
                    if await _find_and_select(prefer_overlay=True):
                        return True
                    # Close non-matching dropdown before trying the next trigger
                    await page.keyboard.press("Escape")
                    await page.wait_for_timeout(200)
                except Exception:  # noqa: BLE001
                    continue
        return False

    # 0) If a visible chip/combobox already displays this active setting, accept it cleanly.
    if allow_already_active_text and await _is_setting_already_active(page, regex_list):
        logger.info("Flow setting [%s] already selected in UI.", setting_label)
        return True

    # 1) Try directly if already visible in toolbar/panel
    if await _find_and_select(prefer_overlay=False):
        return True

    # 2) Try specific dropdown/combobox triggers (including generic comboboxes/menu buttons)
    all_triggers = list(trigger_selectors or []) + [
        "[role='combobox']",
        "button[aria-haspopup='listbox']",
        "button[aria-haspopup='menu']",
    ]
    if await _try_triggers(all_triggers):
        return True

    # 3) Open general Settings / More options panel and retry both direct & triggers
    await _open_settings_panel_if_needed(page)
    if allow_already_active_text and await _is_setting_already_active(page, regex_list):
        logger.info("Flow setting [%s] already selected in settings panel.", setting_label)
        return True
    if await _find_and_select(prefer_overlay=True):
        return True
    if await _try_triggers(all_triggers):
        return True

    diag = await _dump_flow_ui_diagnostics(page, setting_label)
    if not required:
        logger.warning(
            "Optional/default-handled Flow setting [%s] not exposed in current UI — continuing with default. "
            "Visible controls: %s",
            setting_label,
            diag,
        )
        return False

    raise RuntimeError(
        f"Failed to enforce required Google Flow setting [{setting_label}]. "
        f"Visible UI controls: {diag}"
    )


async def _enforce_duration_10s(page: Page) -> None:
    """Enforce 10 seconds via dropdown/button OR Omni 1.2 Flash slider/range control."""
    selected = await _click_matching_option(
        page,
        patterns=[r"\b10\s*s(?:ec(?:ond)?s?)?\b", r"\b10\s+seconds\b"],
        setting_label="Duration = 10 seconds",
        trigger_selectors=[
            "button[aria-label*='Duration' i]",
            "button[aria-label*='Length' i]",
            "button:has-text('5s')",
            "button:has-text('8s')",
            "button:has-text('10s')",
            "button:has-text('seconds')",
        ],
        allow_already_active_text=True,
        required=False,
    )
    if selected:
        return

    # Check if Omni 1.2 Flash exposes a slider or numeric duration input instead of buttons
    range_input = page.locator("input[type='range']").first
    try:
        if await range_input.is_visible(timeout=400):
            await range_input.evaluate(
                """(el) => {
                    const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set;
                    setter.call(el, '10');
                    el.dispatchEvent(new Event('input', { bubbles: true }));
                    el.dispatchEvent(new Event('change', { bubbles: true }));
                }"""
            )
            logger.info("Set Flow duration slider (input[type=range]) to 10s.")
            return
    except Exception:  # noqa: BLE001
        pass

    aria_slider = page.locator("[role='slider']").first
    try:
        if await aria_slider.is_visible(timeout=400):
            await aria_slider.focus()
            for _ in range(20):
                val = await aria_slider.get_attribute("aria-valuenow")
                if val is None:
                    break
                cur = int(float(val))
                if cur == 10:
                    logger.info("Set Flow duration [role=slider] to 10s.")
                    return
                await page.keyboard.press("ArrowRight" if cur < 10 else "ArrowLeft")
                await page.wait_for_timeout(120)
    except Exception:  # noqa: BLE001
        pass

    logger.warning("Duration selector not exposed in current Flow view — continuing with model default.")


async def _enforce_single_output_count(page: Page) -> None:
    """Ensure Output Count is strictly set to 1 single video (1 / 1x), never 2 or 4."""
    # Direct Quick-Flows / Flow editor quantity button check first
    qty_btn = page.get_by_role(
        "button",
        name=re.compile(r"^(1|1x|2|2x|4|4x|1 video)$|outputs|count|quantity", re.I),
    )
    try:
        if await qty_btn.count() > 0 and await qty_btn.first.is_visible(timeout=500):
            cur_text = (await qty_btn.first.inner_text()).strip()
            if re.match(r"^(?:x?1|1x|1\s*video)$", cur_text, re.I):
                logger.info("Flow setting [Output Count = 1] already active (%s).", cur_text)
                return
            await qty_btn.first.click()
            await page.wait_for_timeout(300)
            one_opt = page.get_by_role("option", name=re.compile(r"^1\b")).or_(
                page.get_by_text(re.compile(r"^1(\s*video|\s*output|x)?$", re.I))
            )
            if await one_opt.count() > 0 and await one_opt.first.is_visible(timeout=500):
                await one_opt.first.click()
                await page.wait_for_timeout(300)
                logger.info("Selected Flow setting [Output Count = 1] via quantity button.")
                return
            await page.keyboard.press("Escape")
    except Exception:  # noqa: BLE001
        pass

    await _click_matching_option(
        page,
        patterns=[
            r"^\s*x?1\s*$",
            r"^\s*1x\s*$",
            r"\bx1\b",
            r"\b1x\b",
            r"^1(\s*video|\s*output|x)?$",
            r"\b1\s*(?:video|output|result)\b",
            r"Outputs?\s*(?:per\s*prompt)?\s*:\s*1\b",
        ],
        setting_label="Output Count = 1 (x1)",
        trigger_selectors=[
            "button[aria-label*='output' i]",
            "button[aria-label*='count' i]",
            "button[aria-label*='quantity' i]",
            "button[aria-label*='variation' i]",
            "button:has-text('Outputs')",
            "button:has-text('x1')",
            "button:has-text('x2')",
            "button:has-text('x4')",
        ],
        allow_already_active_text=True,
        required=False,
    )

    # Extra safety check: verify x2 / x4 are NOT selected
    for bad_pattern in (r"^\s*x?[24]\s*$", r"^\s*[24]x\s*$"):
        bad_loc = page.get_by_role("radio", name=re.compile(bad_pattern, re.IGNORECASE)).first
        try:
            if await bad_loc.is_visible(timeout=250):
                if await bad_loc.get_attribute("aria-checked") == "true":
                    raise RuntimeError("Safety abort: Output count > 1 detected after selection.")
        except RuntimeError:
            raise
        except Exception:  # noqa: BLE001
            continue


async def _click_composer_mode_pill(page: Page) -> bool:
    """Locate the bottom composer bar near the prompt box and click its Nano/Image/Video mode pill."""
    try:
        prompt_box = await _get_bottom_prompt_box(page)
    except Exception:  # noqa: BLE001
        prompt_box = None

    skip_re = re.compile(
        r"^(?:\+|add|clear|close|dismiss|send|upload|mic|arrow_forward|start generation|generate|submit)$",
        re.I,
    )

    if prompt_box is not None:
        container = prompt_box
        for depth in range(1, 7):
            container = container.locator("xpath=..")
            btns = container.locator("button, [role='button']")
            cnt = await _safe_count(btns)
            if cnt < 2 or cnt > 12:
                continue

            described: list[tuple[int, str, str, object]] = []
            for idx in range(cnt):
                cand = btns.nth(idx)
                if not await _safe_is_visible(cand, 150) or await _is_in_agent_sidebar(cand):
                    continue
                try:
                    box = await cand.bounding_box()
                    if not box or box["y"] < 200 or box["width"] < 20 or box["height"] < 18:
                        continue
                    txt = (await cand.inner_text()).strip()
                    aria = (await cand.get_attribute("aria-label") or "").strip()
                    described.append((idx, txt, aria, cand))
                except Exception:  # noqa: BLE001
                    continue

            if described:
                logger.info(
                    "Bottom composer container (depth=%d) buttons: %s",
                    depth,
                    [(t, a) for _, t, a, _ in described],
                )
                # First pass: match known mode/settings labels
                mode_re = re.compile(r"Nano|Image|Video|720p|360p|10\s*s|x[124]|Omni|Veo|Agent", re.I)
                for _, txt, aria, cand in described:
                    combined = f"{txt} {aria}".strip()
                    if mode_re.search(combined) and not skip_re.match(txt or aria):
                        logger.info("Clicking composer mode pill: text=%r aria=%r", txt, aria)
                        await cand.click()
                        await asyncio.sleep(0.5)
                        return True
                # Second pass: click the non-submit, non-add pill button in the bar
                for _, txt, aria, cand in described:
                    combined = f"{txt} {aria}".strip()
                    if combined and (skip_re.match(txt) or skip_re.match(aria)):
                        continue
                    if txt in ("+", "→", "↑", ""):
                        if "mode" not in aria.lower() and "model" not in aria.lower() and "setting" not in aria.lower():
                            continue
                    logger.info("Clicking fallback composer pill: text=%r aria=%r", txt, aria)
                    await cand.click()
                    await asyncio.sleep(0.5)
                    return True

    bottom_pill = await _find_bottom_pill_button(
        page,
        re.compile(r"Nano|Image|Video|Agent|720p|360p|10\s*s|x[124]|Omni|Veo", re.I),
    )
    if not bottom_pill:
        vp = page.viewport_size or {"width": 1360, "height": 900}
        min_y = vp["height"] * 0.45
        fb_loc = page.locator(
            "button:has-text('Nano'), button:has-text('Image'), button:has-text('Video'), button:has-text('720p'), button:has-text('x1'), button:has-text('x4')"
        )
        cnt = await _safe_count(fb_loc)
        for idx in range(cnt - 1, -1, -1):
            cand = fb_loc.nth(idx)
            if not await _safe_is_visible(cand, 150) or await _is_in_agent_sidebar(cand):
                continue
            try:
                box = await cand.bounding_box()
                if box and box["y"] >= min_y:
                    bottom_pill = cand
                    break
            except Exception:  # noqa: BLE001
                continue

    if bottom_pill:
        try:
            pill_txt = (await bottom_pill.inner_text()).strip()
            pill_aria = (await bottom_pill.get_attribute("aria-label")) or ""
            logger.info("Clicking bottom Nano/Mode pill: text=%r aria=%r", pill_txt, pill_aria)
        except Exception:  # noqa: BLE001
            logger.info("Clicking bottom Nano/Mode pill...")
        await bottom_pill.click()
        await asyncio.sleep(0.5)
        return True
    return False


async def _enforce_google_flow_settings(context: BrowserContext, page: Page) -> Page:
    """Directly target the bottom Nano/Video pill below frames and set Video -> Ingredients -> 9:16 -> x1 -> 10s (30 credits) -> 720p."""
    page = await _get_active_page(context, page)
    await _close_agent_sidebar_if_open(page)
    logger.info("Configuring bottom Flow bar (Nano -> Video -> Ingredients -> 9:16 -> Omni 1.2 Flash -> 720p -> 10 Sec -> x1)...")

    async def _popup_has_video_controls() -> bool:
        # Check Video-only controls across button/radio/tab/text, NOT 9:16 or x1 which exist in Image mode too
        for role in ("button", "tab", "radio"):
            for pat in (r"^Ingredients$", r"^Frames$", r"^720p$"):
                if await _safe_is_visible(page.get_by_role(role, name=re.compile(pat, re.I)).first, 150):
                    return True
        for pat in (r"10\s*Sec", r"Omni\s*1\.2\s*Flash"):
            if await _safe_is_visible(page.get_by_text(re.compile(pat, re.I)).first, 150):
                return True
        return False

    async def _click_popup_toggle(pattern: str, label: str) -> bool:
        """Click a segmented toggle inside the Flow popup across radio/tab/button/menuitemradio/text."""
        rx = re.compile(pattern, re.I)
        for role in ("radio", "tab", "button", "menuitemradio", "option"):
            loc = page.get_by_role(role, name=rx)
            cnt = await _safe_count(loc)
            for idx in range(cnt - 1, -1, -1):
                cand = loc.nth(idx)
                if not await _safe_is_visible(cand, 200) or await _is_in_agent_sidebar(cand):
                    continue
                try:
                    box = await cand.bounding_box()
                    if box and box["y"] < 80:
                        continue
                    txt = (await cand.inner_text()).strip()
                    if len(txt) > 22:
                        continue
                    await cand.click()
                    await asyncio.sleep(0.25)
                    logger.info("Selected %s via role=%s (%r).", label, role, txt)
                    return True
                except Exception:  # noqa: BLE001
                    continue

        # Fallback: visible text match in lower 75% of canvas (outside Agent sidebar)
        vp = page.viewport_size or {"width": 1360, "height": 900}
        txt_loc = page.get_by_text(rx)
        cnt = await _safe_count(txt_loc)
        for idx in range(cnt - 1, -1, -1):
            cand = txt_loc.nth(idx)
            if not await _safe_is_visible(cand, 200) or await _is_in_agent_sidebar(cand):
                continue
            try:
                box = await cand.bounding_box()
                if box and box["y"] >= vp["height"] * 0.25:
                    await cand.click()
                    await asyncio.sleep(0.25)
                    logger.info("Selected %s via text match.", label)
                    return True
            except Exception:  # noqa: BLE001
                continue
        return False

    async def _select_video_mode_in_popup() -> bool:
        # Try every interactive element type Google Flow uses for "Video" (tab, radio, button, menuitem, option, text)
        for role in ("tab", "radio", "menuitem", "menuitemradio", "option", "button"):
            loc = page.get_by_role(role, name=re.compile(r"^\s*(?:Create\s+)?Video\b", re.I))
            cnt = await _safe_count(loc)
            for idx in range(cnt - 1, -1, -1):
                cand = loc.nth(idx)
                if not await _safe_is_visible(cand, 250) or await _is_in_agent_sidebar(cand):
                    continue
                try:
                    box = await cand.bounding_box()
                    if box and box["y"] < 80:
                        continue
                    # Don't re-click a closed bottom pill that already shows "Video · 720p..."
                    txt = (await cand.inner_text()).strip()
                    if len(txt) > 18 or "720p" in txt.lower() or "360p" in txt.lower():
                        continue
                    if "true" in (
                        await cand.get_attribute("aria-selected"),
                        await cand.get_attribute("aria-checked"),
                        await cand.get_attribute("aria-pressed"),
                    ):
                        logger.info("'Video' mode already active (role=%s).", role)
                        return True
                    await cand.click()
                    await asyncio.sleep(0.4)
                    logger.info("Clicked 'Video' mode via role=%s (%r).", role, txt)
                    return True
                except Exception:  # noqa: BLE001
                    continue

        # Fallback: exact visible text "Video" in the bottom half of the canvas
        vp = page.viewport_size or {"width": 1360, "height": 900}
        txt_loc = page.get_by_text(re.compile(r"^\s*Video\s*$", re.I))
        cnt = await _safe_count(txt_loc)
        for idx in range(cnt - 1, -1, -1):
            cand = txt_loc.nth(idx)
            if not await _safe_is_visible(cand, 250) or await _is_in_agent_sidebar(cand):
                continue
            try:
                box = await cand.bounding_box()
                if box and box["y"] >= vp["height"] * 0.25:
                    await cand.click()
                    await asyncio.sleep(0.4)
                    logger.info("Clicked 'Video' mode via text match.")
                    return True
            except Exception:  # noqa: BLE001
                continue
        return False

    # 1. Open the bottom 'Nano' / 'Image' / 'Video' pill ONLY if Video controls aren't already open
    if not await _popup_has_video_controls():
        if await _click_composer_mode_pill(page):
            page = await _get_active_page(context, page)

    # 2. Switch from Image/Nano/Agent -> Video (try twice if first click only switched a menu)
    for _ in range(2):
        if await _popup_has_video_controls():
            await _select_video_mode_in_popup()
            break
        clicked_video = await _select_video_mode_in_popup()
        if not await _popup_has_video_controls():
            if await _click_composer_mode_pill(page):
                page = await _get_active_page(context, page)
        if clicked_video and await _popup_has_video_controls():
            break

    # Strictly require confirmed Video-mode controls before ever filling/submitting prompt
    if not await _popup_has_video_controls():
        diag = await _dump_flow_ui_diagnostics(page, "Video mode controls not visible")
        raise RuntimeError(
            f"Google Flow did not switch to Video mode (refusing to submit in Image/Agent mode). Visible: {diag}"
        )

    # 3. Select "Ingredients" (instead of Frames)
    await _click_popup_toggle(r"^\s*Ingredients\s*$", "Ingredients (instead of Frames)")

    # 4. Select "9:16" aspect ratio
    await _click_popup_toggle(r"^\s*9:16\s*$", "9:16 aspect ratio")

    # 5. Select "Omni 1.2 Flash" model if dropdown is visible inside popup
    model_dropdown = page.get_by_text(re.compile(r"Omni\s*1\.2\s*Flash|Omni|Veo", re.I)).first
    if await _safe_is_visible(model_dropdown, 450):
        txt_now = ""
        try:
            txt_now = (await model_dropdown.inner_text()).strip()
        except Exception:  # noqa: BLE001
            pass
        if not re.search(r"Omni\s*1\.2\s*Flash", txt_now, re.I):
            try:
                await model_dropdown.click()
                await asyncio.sleep(0.3)
                omni_opt = (
                    page.locator("[role='option'], [role='menuitem'], [role='menuitemradio']")
                    .filter(has_text=re.compile(r"Omni\s*1\.2\s*Flash", re.I))
                    .first
                )
                if await _safe_count(omni_opt) > 0 and await _safe_is_visible(omni_opt, 450):
                    await omni_opt.click()
                    await asyncio.sleep(0.25)
                    logger.info("Selected Omni 1.2 Flash model.")
                else:
                    omni_text = page.get_by_text(re.compile(r"Omni\s*1\.2\s*Flash", re.I))
                    if await _safe_count(omni_text) > 0 and await _safe_is_visible(omni_text.last, 450):
                        await omni_text.last.click()
                        await asyncio.sleep(0.25)
                        logger.info("Selected Omni 1.2 Flash model.")
            except Exception as exc:  # noqa: BLE001
                logger.warning("Model dropdown step note: %s", exc)
        else:
            logger.info("Model already set to Omni 1.2 Flash.")

    # 6. Select "720p" resolution
    await _click_popup_toggle(r"^\s*720p\s*$", "720p resolution")

    # 7. Select "x1" (NOT x4 — saves credits, single generation only) across radio/tab/button/text
    x1_clicked = await _click_popup_toggle(r"^\s*(?:x1|1x|1)\s*$", "x1 output count")
    if not x1_clicked:
        x1_clicked = await _click_popup_toggle(r"^1\s*(?:video|output)$", "x1 output count")
    if not x1_clicked:
        # If Google Flow shows output count as a collapsed dropdown (e.g. "x2" / "x4"), open it first
        if await _click_popup_toggle(r"^\s*(?:x?[234]|[234]x)\s*$", "output count dropdown"):
            await _click_popup_toggle(r"^\s*(?:x1|1x|1(?:\s*(?:video|output))?)\s*$", "x1 output count")

    # Safety abort if x2 / x3 / x4 is STILL checked after attempting x1 selection
    for bad_pattern in (r"^\s*x?[234]\s*$", r"^\s*[234]x\s*$"):
        for role in ("radio", "tab", "button"):
            bad_loc = page.get_by_role(role, name=re.compile(bad_pattern, re.IGNORECASE)).first
            try:
                if (
                    await _safe_is_visible(bad_loc, 150)
                    and not await _is_in_agent_sidebar(bad_loc)
                    and "true" in (
                        await bad_loc.get_attribute("aria-checked"),
                        await bad_loc.get_attribute("aria-selected"),
                        await bad_loc.get_attribute("aria-pressed"),
                    )
                ):
                    diag = await _dump_flow_ui_diagnostics(page, "Output count > 1 (x2/x4) still active")
                    raise RuntimeError(f"Safety abort: Output count > 1 (x2/x4) detected. Visible: {diag}")
            except RuntimeError:
                raise
            except Exception:  # noqa: BLE001
                continue

    # 8. Verify 10 Sec length (30 credits)
    if await _safe_count(page.get_by_text(re.compile(r"10\s*Sec", re.I))) == 0:
        range_input = page.locator("input[type='range']").first
        if await _safe_is_visible(range_input, 350):
            await range_input.evaluate(
                """(el) => {
                    const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set;
                    setter.call(el, '10');
                    el.dispatchEvent(new Event('input', { bubbles: true }));
                    el.dispatchEvent(new Event('change', { bubbles: true }));
                }"""
            )
            logger.info("Set duration slider to 10 Sec.")
        else:
            aria_slider = page.locator("[role='slider']").first
            if await _safe_is_visible(aria_slider, 350):
                await aria_slider.focus()
                for _ in range(15):
                    val = await aria_slider.get_attribute("aria-valuenow")
                    if val is None or int(float(val)) == 10:
                        break
                    await page.keyboard.press("ArrowRight" if int(float(val)) < 10 else "ArrowLeft")
                    await asyncio.sleep(0.1)
                logger.info("Adjusted duration [role=slider] to 10 Sec.")
    else:
        logger.info("Verified 10 Sec length (30 credits).")

    return await _get_active_page(context, page)


async def _try_save_from_download_trigger(page: Page, trigger: Locator, raw_path: Path, deadline: float) -> bool:
    """Click a Download button/menuitem and save 720p Original size MP4."""
    direct_downloads: list = []

    def _on_download(dl) -> None:
        direct_downloads.append(dl)

    page.once("download", _on_download)
    await trigger.click()
    await asyncio.sleep(0.8)

    if direct_downloads:
        await direct_downloads[0].save_as(str(raw_path))
        return raw_path.exists() and raw_path.stat().st_size > 0

    try:
        page.remove_listener("download", _on_download)
    except Exception:  # noqa: BLE001
        pass

    # Scope resolution options to open menu/popover first so we never click the bottom settings pill
    menu_roots: list[Locator] = []
    for overlay_sel in (
        "[role='menu']",
        "[role='listbox']",
        "[data-radix-popper-content-wrapper]",
        "[role='dialog']",
    ):
        ov = page.locator(overlay_sel).last
        if await _safe_count(ov) > 0 and await _safe_is_visible(ov, 250):
            menu_roots.append(ov)

    res_patterns = (
        r"720p.*original|original.*720p|original\s*size",
        r"\b720p\b",
        r"\boriginal\b",
        r"\b1080p\b",
        r"\bmp4\b",
    )
    for root in [*menu_roots, page]:
        for res_pat in res_patterns:
            res_opt = (
                root.locator("[role='menuitem'], [role='option'], button, a")
                .filter(has_text=re.compile(res_pat, re.I))
            )
            cnt = await _safe_count(res_opt)
            if cnt > 0:
                # Inside an overlay pick first; on full page pick last to avoid settings chip
                cand = res_opt.first if root is not page else res_opt.last
                if await _safe_is_visible(cand, 500):
                    # Skip the bottom settings pill if it accidentally matched on page root
                    try:
                        txt = (await cand.inner_text()).strip()
                        if re.search(r"Video\s*·|10\s*s\s*·|x1", txt, re.I):
                            continue
                    except Exception:  # noqa: BLE001
                        pass
                    logger.info("Clicking download resolution option: %s", res_pat)
                    async with page.expect_download(timeout=90_000) as download_info:
                        await cand.click()
                    download = await download_info.value
                    await download.save_as(str(raw_path))
                    return raw_path.exists() and raw_path.stat().st_size > 0

    upscale_btn = page.get_by_text(re.compile(r"Upscale", re.I))
    if await _safe_count(upscale_btn) > 0 and await _safe_is_visible(upscale_btn.last, 600):
        logger.info("720p/Original option not directly shown; clicking Upscale...")
        await upscale_btn.last.click()
        await asyncio.sleep(3.0)
        upscale_deadline = min(deadline, time.monotonic() + 120)
        while time.monotonic() < upscale_deadline:
            dl_after = page.get_by_role("button", name=re.compile(r"Download", re.I)).last
            if await _safe_count(dl_after) > 0 and await _safe_is_visible(dl_after, 600) and await dl_after.is_enabled():
                async with page.expect_download(timeout=90_000) as download_info:
                    await dl_after.click()
                    for res_pat in res_patterns:
                        opt_after = (
                            page.locator("[role='menuitem'], [role='option'], button, a")
                            .filter(has_text=re.compile(res_pat, re.I))
                            .last
                        )
                        if await _safe_count(opt_after) > 0 and await _safe_is_visible(opt_after, 600):
                            await opt_after.click()
                            break
                download = await download_info.value
                await download.save_as(str(raw_path))
                return raw_path.exists() and raw_path.stat().st_size > 0
            await asyncio.sleep(2.0)

    return False


async def _approve_credits_if_prompted(page: Page) -> bool:
    """Click the 30-credits confirmation/approval button if Google Flow prompts after submit."""
    dialog_btn_patterns = [
        r"\b(?:Use|Spend)\s*\d*\s*credits?\b",
        r"\b30\s*credits?\b",
        r"\b(?:Confirm|Approve|Continue|Proceed|Accept|Generate|Start|OK|Yes)\b",
    ]
    for container_sel in ("[role='dialog']", "[role='alertdialog']"):
        dialog = page.locator(container_sel).last
        if not await _safe_is_visible(dialog, 250):
            continue
        for pat in dialog_btn_patterns:
            candidates = dialog.get_by_role("button", name=re.compile(pat, re.I)).or_(
                dialog.get_by_text(re.compile(pat, re.I))
            )
            cnt = await _safe_count(candidates)
            for idx in range(cnt):
                btn = candidates.nth(idx)
                if not await _safe_is_visible(btn, 200):
                    continue
                try:
                    txt = (await btn.inner_text()).strip()
                    if re.search(r"upgrade|cancel|close|dismiss|buy|learn\s*more", txt, re.I):
                        continue
                    logger.info("Approving Google Flow credit prompt: %r", txt)
                    await btn.click()
                    await asyncio.sleep(0.5)
                    return True
                except Exception:  # noqa: BLE001
                    continue

    # Check standalone confirmation/credit button on page (e.g. "30 credits", "Confirm", "Approve")
    for pat in (
        r"(?:Generate|Confirm|Approve|Use|Spend|Continue).{0,25}\b30\s*credits?\b",
        r"^\s*30\s*credits?\s*$",
        r"^\s*(?:Confirm|Approve)\s*$",
    ):
        btns = page.get_by_role("button", name=re.compile(pat, re.I)).or_(
            page.get_by_text(re.compile(pat, re.I))
        )
        cnt = await _safe_count(btns)
        for idx in range(cnt - 1, -1, -1):
            btn = btns.nth(idx)
            if not await _safe_is_visible(btn, 200):
                continue
            try:
                txt = (await btn.inner_text()).strip()
                if re.search(r"upgrade|cancel|close|dismiss|buy|learn\s*more|will use", txt, re.I):
                    continue
                logger.info("Clicking 30-credits approval button: %r", txt)
                await btn.click()
                await asyncio.sleep(0.5)
                return True
            except Exception:  # noqa: BLE001
                continue

    return False


async def _wait_for_flow_video_and_download(context: BrowserContext, page: Page, raw_path: Path) -> Path:
    """Wait for rendering to finish, then click the 3-dot card menu (or Download) for 720p/1080p."""
    logger.info("Waiting for Google Flow to render video (timeout=%ds)...", GENERATION_TIMEOUT_SEC)
    deadline = time.monotonic() + GENERATION_TIMEOUT_SEC
    card_download_attempts = 0

    while time.monotonic() < deadline:
        page = await _get_active_page(context, page)

        # Approve 30-credits prompt if it appears asynchronously after submission
        await _approve_credits_if_prompted(page)

        # Check for visible policy/quota errors
        err_loc = await _first_visible(
            page,
            [
                "[role='alert']:has-text('limit')",
                "[role='alert']:has-text('error')",
                "[role='alert']:has-text('Unable')",
                "[role='alert']:has-text('Something went wrong')",
                "text=/Something went wrong|insufficient credits|not enough credits|violates/i",
            ],
            timeout_ms=250,
        )
        if err_loc:
            err_text = (await err_loc.inner_text()).strip()
            await _dump_flow_ui_diagnostics(page, f"Flow error: {err_text}")
            raise RuntimeError(f"Google Flow reported an error during generation: {err_text}")

        # Check if generation has finished (<video> playable/visible and no active generation status text)
        video_el = page.locator("video").last
        active_gen_status = await _first_visible(
            page,
            [
                "text=/^\\s*(?:Generating\\b(?!\\s+will\\s+use)|Rendering|In\\s+queue|\\d{1,2}%)/i",
            ],
            timeout_ms=250,
        )

        video_ready = False
        if await _safe_is_visible(video_el, 400):
            try:
                has_media = await video_el.evaluate(
                    "(v) => Boolean(v.currentSrc || v.src || v.querySelector('source[src]') || v.readyState >= 1)"
                )
                video_ready = bool(has_media)
            except Exception:  # noqa: BLE001
                video_ready = True

        # Also check if a Download button is already visible directly (even if <video> hasn't loaded src)
        direct_dl_ready = await _first_visible(
            page,
            [
                "button[aria-label*='Download' i]",
                "a[aria-label*='Download' i]",
                "button:has-text('Download')",
            ],
            timeout_ms=250,
        )

        if (video_ready or direct_dl_ready) and not active_gen_status:
            # Hover over the rendered video card so overlay controls (3-dot menu / Download) appear
            if video_ready:
                try:
                    await video_el.hover()
                    await asyncio.sleep(0.5)
                except Exception:  # noqa: BLE001
                    pass

            async def _attempt_card_download() -> bool:
                # 1. Try clicking the 3-dot menu button on the generated video card (skip top navbar y < 80)
                card_menu_selectors = [
                    "button:has-text('more_vert')",
                    "button:has-text('more_horiz')",
                    "button[aria-label*='More options' i]",
                    "button[aria-label*='More actions' i]",
                    "button[aria-label*='Options' i]",
                    "button[aria-label*='More' i]",
                ]
                for m_sel in card_menu_selectors:
                    m_loc = page.locator(m_sel)
                    cnt = await _safe_count(m_loc)
                    for idx in range(cnt - 1, -1, -1):
                        m_btn = m_loc.nth(idx)
                        if not await _safe_is_visible(m_btn, 250):
                            continue
                        try:
                            box = await m_btn.bounding_box()
                            if box and box["y"] < 80:
                                continue
                            await m_btn.click()
                            await asyncio.sleep(0.45)
                            menu_dl = await _first_visible(
                                page,
                                [
                                    "[role='menuitem']:has-text('Download')",
                                    "button:has-text('Download')",
                                    "a:has-text('Download')",
                                    "text=/^\\s*Download\\s*$/i",
                                ],
                                timeout_ms=900,
                            )
                            if menu_dl and await _try_save_from_download_trigger(page, menu_dl, raw_path, deadline):
                                logger.info("Saved 720p raw video via 3-dot menu: %s (%d bytes)", raw_path, raw_path.stat().st_size)
                                return True
                            await page.keyboard.press("Escape")
                            await asyncio.sleep(0.2)
                        except Exception as exc:  # noqa: BLE001
                            logger.warning("3-dot download attempt note: %s", exc)

                # 2. Try direct Download button if exposed directly on card/modal
                dl_btn = await _first_visible(
                    page,
                    [
                        "button[aria-label*='Download' i]",
                        "a[aria-label*='Download' i]",
                        "button:has-text('Download')",
                        "a:has-text('Download')",
                    ],
                    timeout_ms=500,
                )
                if dl_btn:
                    try:
                        if await _try_save_from_download_trigger(page, dl_btn, raw_path, deadline):
                            logger.info("Saved 720p raw video via direct Download: %s (%d bytes)", raw_path, raw_path.stat().st_size)
                            return True
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("Direct download attempt note: %s", exc)
                return False

            if await _attempt_card_download():
                return raw_path

            # Click/open the video card so its detail viewer + 3-dot menu / Download button appear
            if video_ready:
                try:
                    logger.info("Opening generated video card to access 3-dot / 720p Original download...")
                    await video_el.click()
                    await asyncio.sleep(1.2)
                    if await _attempt_card_download():
                        return raw_path
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Opening video card attempt note: %s", exc)

            # 3. Fallback: only grab <video src> after giving 3-dot / Download menu 3 attempts (~10s)
            card_download_attempts += 1
            if card_download_attempts >= 3:
                try:
                    src = await video_el.evaluate("(v) => v.currentSrc || v.src || (v.querySelector('source') && v.querySelector('source').src) || ''")
                    if src:
                        if src.startswith("blob:"):
                            b64_data = await page.evaluate(
                                """async (blobUrl) => {
                                    const res = await fetch(blobUrl);
                                    const buf = await res.arrayBuffer();
                                    const bytes = new Uint8Array(buf);
                                    let binary = '';
                                    for (let i = 0; i < bytes.byteLength; i++) binary += String.fromCharCode(bytes[i]);
                                    return btoa(binary);
                                }""",
                                src,
                            )
                            raw_path.write_bytes(base64.b64decode(b64_data))
                            logger.info("Saved raw video from blob src: %s", raw_path)
                            return raw_path
                        if src.startswith("http"):
                            cookies = await page.context.cookies()
                            cookie_header = "; ".join(f"{c['name']}={c['value']}" for c in cookies)
                            resp = requests.get(src, headers={"Cookie": cookie_header}, timeout=120)
                            resp.raise_for_status()
                            raw_path.write_bytes(resp.content)
                            logger.info("Saved raw video from http src: %s", raw_path)
                            return raw_path
                except Exception:  # noqa: BLE001
                    pass

        await asyncio.sleep(2.5)

    raise TimeoutError(f"Google Flow video generation did not complete within {GENERATION_TIMEOUT_SEC}s.")


async def generate_video_with_google_flow(context: BrowserContext, prompt: str, raw_path: Path) -> Path:
    """Open Google Flow, enter New Project, configure bottom Video bar, paste prompt, hit Enter, download."""
    page = await _get_active_page(context)
    logger.info("Navigating to Google Flow: %s", GOOGLE_FLOW_URL)
    await page.goto(GOOGLE_FLOW_URL, wait_until="domcontentloaded", timeout=60_000)

    page = await _ensure_flow_workspace_ready(context, page)
    page = await _enforce_google_flow_settings(context, page)

    # Dismiss the settings popover/backdrop cleanly before clicking the bottom prompt box
    try:
        await page.keyboard.press("Escape")
        await asyncio.sleep(0.3)
        r916 = page.get_by_role("button", name=re.compile(r"^9:16$", re.I)).first
        if await _safe_is_visible(r916, 200):
            vp = page.viewport_size or {"width": 1360, "height": 900}
            await page.mouse.click(vp["width"] * 0.4, vp["height"] * 0.25)
            await asyncio.sleep(0.3)
    except Exception:  # noqa: BLE001
        pass

    # Ensure the right-hand Agent sidebar is closed so it never captures the prompt box
    await _close_agent_sidebar_if_open(page)

    # Locate the bottom prompt box (explicitly below the frames, never top search bar or Agent sidebar)
    prompt_box = await _get_bottom_prompt_box(page)
    if not prompt_box:
        # Fallback if the composer lives in the visible 'What do you want to create?' input outside Agent sidebar
        fb_candidates = page.get_by_placeholder(re.compile(r"What do you want to create", re.I))
        fb_cnt = await _safe_count(fb_candidates)
        for idx in range(fb_cnt - 1, -1, -1):
            cand = fb_candidates.nth(idx)
            if await _safe_is_visible(cand, 300) and not await _is_in_agent_sidebar(cand):
                prompt_box = cand
                break
    if not prompt_box:
        diag = await _dump_flow_ui_diagnostics(page, "Bottom prompt box missing")
        raise RuntimeError(f"Could not locate bottom Google Flow prompt box. Visible: {diag}")

    logger.info("Filling bottom prompt box (%d chars) and hitting Enter...", len(prompt))
    try:
        await prompt_box.scroll_into_view_if_needed()
    except Exception:  # noqa: BLE001
        pass
    try:
        await prompt_box.click(timeout=5000)
    except Exception:  # noqa: BLE001
        await prompt_box.click(force=True)
    await asyncio.sleep(0.25)
    try:
        await prompt_box.fill(prompt)
    except Exception:  # noqa: BLE001
        await prompt_box.focus()
        await page.keyboard.insert_text(prompt)
    await asyncio.sleep(0.35)

    # Hit Enter to submit, then verify prompt actually submitted (do NOT match "Generating will use 30 credits"!)
    async def _generation_actually_started() -> bool:
        current_val: Optional[str] = None
        try:
            current_val = (await prompt_box.input_value(timeout=300)).strip()
        except Exception:  # noqa: BLE001
            try:
                current_val = (await prompt_box.inner_text(timeout=300)).strip()
            except Exception:  # noqa: BLE001
                current_val = None
        if current_val is not None and (
            len(current_val) == 0 or re.match(r"^What do you want to create", current_val, re.I)
        ):
            return True
        real_spinner = await _first_visible(
            page,
            [
                "[role='progressbar']",
                "text=/^\\s*(?:Generating\\b(?!\\s+will\\s+use)|Rendering|In\\s+queue)/i",
            ],
            timeout_ms=500,
        )
        return real_spinner is not None

    await prompt_box.press("Enter")
    await asyncio.sleep(0.9)
    await _approve_credits_if_prompted(page)

    if not await _generation_actually_started():
        try:
            await prompt_box.focus()
            await page.keyboard.press("Enter")
            await asyncio.sleep(0.9)
            await _approve_credits_if_prompted(page)
        except Exception:  # noqa: BLE001
            pass

    if not await _generation_actually_started():
        # Click the bottom-center arrow/submit button (never 'X' clear button or Agent sidebar)
        submit_btn = await _find_bottom_pill_button(
            page,
            re.compile(r"Start generation|Generate|Create|Send|Submit|arrow_forward|30\s*credits?", re.I),
        )
        if not submit_btn:
            arrow_loc = page.locator("button:has-text('arrow_forward')")
            cnt = await _safe_count(arrow_loc)
            for idx in range(cnt - 1, -1, -1):
                cand = arrow_loc.nth(idx)
                if await _safe_is_visible(cand, 300) and not await _is_in_agent_sidebar(cand):
                    submit_btn = cand
                    break
        if submit_btn:
            try:
                if await submit_btn.is_enabled():
                    logger.info("Clicking bottom submit / arrow button...")
                    await submit_btn.click()
                    await asyncio.sleep(1.0)
                    await _approve_credits_if_prompted(page)
            except Exception:  # noqa: BLE001
                pass

    downloaded_path = await _wait_for_flow_video_and_download(context, page, raw_path)
    if not downloaded_path.exists() or downloaded_path.stat().st_size < 100_000:
        diag = await _dump_flow_ui_diagnostics(page, "Mandatory MP4 download missing or too small")
        raise RuntimeError(
            f"Mandatory Google Flow MP4 download failed or produced an invalid file ({downloaded_path}). Visible: {diag}"
        )
    return downloaded_path


def _find_local_cli_command(raw_path: Path, clean_path: Path) -> Optional[list[str]]:
    """Locate locally installed `@pilio/gemini-watermark-remover` CLI without hanging."""
    for exe_name in ("gwr", "gemini-watermark-remover"):
        bin_path = shutil.which(exe_name)
        if bin_path:
            return [
                bin_path,
                "remove",
                str(raw_path),
                "--output",
                str(clean_path),
                "--overwrite",
                "--json",
            ]

    npx_bin = shutil.which("npx")
    if npx_bin:
        try:
            # Probe `--no-install` with DEVNULL stdin so npx.CMD never hangs waiting for input on Windows.
            probe = subprocess.run(
                [npx_bin, "--no-install", "@pilio/gemini-watermark-remover", "--version"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            if probe.returncode == 0:
                return [
                    npx_bin,
                    "--no-install",
                    "@pilio/gemini-watermark-remover",
                    "remove",
                    str(raw_path),
                    "--output",
                    str(clean_path),
                    "--overwrite",
                    "--json",
                ]
        except Exception as exc:  # noqa: BLE001
            logger.warning("Local npx CLI probe failed/timed out (%s); falling back to browser.", exc)

    return None


def try_cli_watermark_removal(raw_path: Path, clean_path: Path) -> bool:
    """Run local `@pilio/gemini-watermark-remover` CLI if available. Returns True on success."""
    cmd = _find_local_cli_command(raw_path, clean_path)
    if not cmd:
        logger.info("Local `gwr` / `@pilio/gemini-watermark-remover` CLI not found; will use Playwright fallback.")
        return False

    logger.info("Running local watermark remover CLI: %s", " ".join(cmd))
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=WATERMARK_TIMEOUT_SEC,
            check=False,
        )
        if proc.returncode == 0 and clean_path.exists() and clean_path.stat().st_size > 0:
            logger.info("CLI watermark removal succeeded: %s (%d bytes)", clean_path, clean_path.stat().st_size)
            return True
        logger.warning(
            "CLI watermark remover failed (rc=%d). stderr=%s",
            proc.returncode,
            proc.stderr.strip()[:500],
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("CLI watermark remover raised error: %s", exc)

    return False


async def remove_watermark_via_browser(context: BrowserContext, raw_path: Path, clean_path: Path) -> Path:
    """Fallback: use Chrome/Edge WebCodecs on https://geminiwatermarkremover.io/video."""
    page = await context.new_page()
    try:
        logger.info("Opening watermark remover web app: %s", WATERMARK_REMOVER_URL)
        await page.goto(WATERMARK_REMOVER_URL, wait_until="domcontentloaded", timeout=60_000)

        # Pause cleanly if Cloudflare/CAPTCHA gate blocks the page
        gate = await _first_visible(
            page,
            ["iframe[src*='turnstile']", "iframe[src*='recaptcha']", "text=/Verify you are human/i"],
            timeout_ms=1500,
        )
        if gate:
            logger.warning(
                "[MANUAL ACTION REQUIRED] Verification/CAPTCHA detected on %s. "
                "Complete it in the browser window; waiting up to %ds...",
                WATERMARK_REMOVER_URL,
                MANUAL_INTERVENTION_TIMEOUT_SEC,
            )
            deadline_gate = time.monotonic() + MANUAL_INTERVENTION_TIMEOUT_SEC
            while time.monotonic() < deadline_gate:
                if await page.locator("input[type='file']").count() > 0:
                    break
                await page.wait_for_timeout(2000)

        file_input = page.locator("input[type='file']").first
        await file_input.wait_for(state="attached", timeout=30_000)
        logger.info("Uploading raw MP4 to watermark remover: %s", raw_path)
        await file_input.set_input_files(str(raw_path))

        # Wait specifically for "Start Local Cleanup" (never match generic "Start" like "Get Started")
        start_selectors = [
            "button:has-text('Start Local Cleanup')",
            "[role='button']:has-text('Start Local Cleanup')",
            "a:has-text('Start Local Cleanup')",
            "button:has-text('Local Cleanup')",
            "button:has-text('Remove Watermark')",
        ]

        async def _try_click_cleanup_start() -> bool:
            btn = page.get_by_role(
                "button",
                name=re.compile(r"Start\s+Local\s+Cleanup|Local\s+Cleanup|Remove\s+Watermark", re.I),
            ).or_(page.get_by_text(re.compile(r"^\s*Start\s+Local\s+Cleanup\s*$", re.I))).first
            try:
                if await _safe_count(btn) > 0 and await _safe_is_visible(btn, 400) and await btn.is_enabled():
                    await btn.scroll_into_view_if_needed()
                    try:
                        await btn.click(timeout=3000)
                    except Exception:  # noqa: BLE001
                        await btn.click(force=True)
                    logger.info("Clicked watermark cleanup button: %s", (await btn.inner_text()).strip())
                    return True
            except Exception:  # noqa: BLE001
                pass

            fallback_btn = await _first_visible(page, start_selectors, timeout_ms=400)
            if fallback_btn:
                try:
                    if await fallback_btn.is_enabled():
                        await fallback_btn.scroll_into_view_if_needed()
                        try:
                            await fallback_btn.click(timeout=3000)
                        except Exception:  # noqa: BLE001
                            await fallback_btn.click(force=True)
                        logger.info("Clicked watermark cleanup button: %s", (await fallback_btn.inner_text()).strip())
                        return True
                except Exception:  # noqa: BLE001
                    pass
            return False

        clicked_start = False
        last_start_click = 0.0
        start_deadline = time.monotonic() + 20
        while time.monotonic() < start_deadline:
            if await _try_click_cleanup_start():
                clicked_start = True
                last_start_click = time.monotonic()
                await page.wait_for_timeout(1500)
                break
            await page.wait_for_timeout(500)

        logger.info("Waiting for frame-by-frame WebCodecs watermark removal (timeout=%ds)...", WATERMARK_TIMEOUT_SEC)
        deadline = time.monotonic() + WATERMARK_TIMEOUT_SEC
        download_selectors = [
            "a[download]",
            "button:has-text('Download'):not(:has-text('Extension'))",
            "a:has-text('Download'):not(:has-text('Extension'))",
        ]

        while time.monotonic() < deadline:
            dl_btn = await _first_visible(page, download_selectors, timeout_ms=1000)
            if dl_btn and await dl_btn.is_enabled():
                async with page.expect_download(timeout=60_000) as download_info:
                    await dl_btn.click()
                download = await download_info.value
                await download.save_as(str(clean_path))
                if clean_path.exists() and clean_path.stat().st_size > 0:
                    logger.info("Browser watermark removal saved: %s (%d bytes)", clean_path, clean_path.stat().st_size)
                    return clean_path

            # Retry clicking "Start Local Cleanup" only if not processing and Download isn't ready yet
            processing = await _first_visible(
                page,
                ["text=/Processing|Removing|Encoding|Decoding|\\d{1,2}%/i"],
                timeout_ms=250,
            )
            if not processing and (not clicked_start or (time.monotonic() - last_start_click) >= 6.0):
                if await _try_click_cleanup_start():
                    clicked_start = True
                    last_start_click = time.monotonic()

            await page.wait_for_timeout(2000)

        raise TimeoutError(f"Watermark removal did not finish within {WATERMARK_TIMEOUT_SEC}s.")
    finally:
        try:
            if not page.is_closed():
                await page.close()
        except Exception:  # noqa: BLE001
            pass


def _resolve_page_access_token(page_id: str, token: str) -> tuple[str, dict]:
    """Ensure we hold a Page Access Token for `page_id`, auto-exchanging if a User Token was provided."""
    me_resp = requests.get(
        f"{FB_GRAPH_BASE}/me",
        params={"fields": "id,name", "access_token": token},
        timeout=20,
    )
    if not me_resp.ok:
        raise RuntimeError(f"Invalid FB_PAGE_ACCESS_TOKEN ({me_resp.status_code}): {me_resp.text}")
    me_data = me_resp.json()
    if str(me_data.get("id")) == str(page_id):
        return token, {"token_type": "page", "me": me_data}

    # Provided token is a User/System token — try exchanging it for the Page's own Access Token
    logger.warning(
        "FB_PAGE_ACCESS_TOKEN belongs to %s (%s), not Page %s; exchanging for Page Access Token...",
        me_data.get("name"),
        me_data.get("id"),
        page_id,
    )
    page_resp = requests.get(
        f"{FB_GRAPH_BASE}/{page_id}",
        params={"fields": "id,name,access_token", "access_token": token},
        timeout=20,
    )
    if page_resp.ok:
        page_data = page_resp.json()
        exchanged = page_data.get("access_token")
        if exchanged:
            logger.info("Successfully exchanged User Token for Page Access Token (%s).", page_data.get("name"))
            return exchanged, {"token_type": "exchanged_from_user", "me": me_data, "page": {"id": page_id, "name": page_data.get("name")}}

    raise RuntimeError(
        f"FB_PAGE_ACCESS_TOKEN belongs to user '{me_data.get('name')}' (id={me_data.get('id')}), "
        f"not Page {page_id}, and could not be exchanged for a Page Access Token ({page_resp.text}). "
        "Generate a Page Access Token for Porch USA in Meta Graph API Explorer with "
        "pages_show_list, pages_read_engagement, and pages_manage_posts."
    )


def check_facebook_token() -> dict:
    """Inspect FB_PAGE_ID and FB_PAGE_ACCESS_TOKEN type and granted Meta permissions."""
    page_id = os.getenv("FB_PAGE_ID", "").strip()
    token = os.getenv("FB_PAGE_ACCESS_TOKEN", "").strip()
    if not page_id or not token:
        raise RuntimeError("FB_PAGE_ID and FB_PAGE_ACCESS_TOKEN must be set in .env.")

    me_resp = requests.get(f"{FB_GRAPH_BASE}/me", params={"fields": "id,name", "access_token": token}, timeout=20)
    perms_resp = requests.get(f"{FB_GRAPH_BASE}/me/permissions", params={"access_token": token}, timeout=20)
    me_json = me_resp.json() if me_resp.content else {}
    perms_json = perms_resp.json() if perms_resp.content else {}
    granted = [p["permission"] for p in perms_json.get("data", []) if p.get("status") == "granted"]
    required = ["pages_show_list", "pages_read_engagement", "pages_manage_posts"]
    missing = [p for p in required if p not in granted]

    resolved_ok = False
    resolve_note = ""
    try:
        _, info = _resolve_page_access_token(page_id, token)
        resolved_ok = True
        resolve_note = info.get("token_type", "")
    except Exception as exc:  # noqa: BLE001
        resolve_note = str(exc)

    return {
        "page_id": page_id,
        "token_owner": me_json,
        "is_page_token": str(me_json.get("id")) == str(page_id),
        "can_resolve_page_token": resolved_ok,
        "resolve_note": resolve_note,
        "granted_permissions": granted,
        "missing_required_permissions": missing,
    }


def publish_reel_to_facebook(video_path: Path, caption: str, hashtags: str) -> dict:
    """Publish a cleaned MP4 Reel via Meta Graph API v27.0 (3-step upload)."""
    page_id = os.getenv("FB_PAGE_ID", "").strip()
    raw_token = os.getenv("FB_PAGE_ACCESS_TOKEN", "").strip()
    if not page_id or not raw_token:
        raise RuntimeError("FB_PAGE_ID and FB_PAGE_ACCESS_TOKEN must be set in .env to publish.")
    if not video_path.exists():
        raise FileNotFoundError(f"Clean video file not found: {video_path}")

    token, _ = _resolve_page_access_token(page_id, raw_token)

    file_size = video_path.stat().st_size
    endpoint = f"{FB_GRAPH_BASE}/{page_id}/video_reels"

    # Step 1: upload_phase=start
    logger.info("Meta Reels Step 1/3: upload_phase=start for page %s", page_id)
    start_resp = requests.post(
        endpoint,
        data={"upload_phase": "start", "access_token": token},
        timeout=30,
    )
    if not start_resp.ok:
        raise RuntimeError(f"Meta Step 1 failed ({start_resp.status_code}): {start_resp.text}")
    start_data = start_resp.json()
    video_id = start_data["video_id"]
    upload_url = start_data["upload_url"]

    # Step 2: binary upload to rupload.facebook.com
    logger.info("Meta Reels Step 2/3: uploading %d bytes to %s", file_size, upload_url)
    with video_path.open("rb") as fh:
        upload_resp = requests.post(
            upload_url,
            headers={
                "Authorization": f"OAuth {token}",
                "offset": "0",
                "file_size": str(file_size),
                "Content-Type": "application/octet-stream",
            },
            data=fh,
            timeout=300,
        )
    if not upload_resp.ok:
        raise RuntimeError(f"Meta Step 2 failed ({upload_resp.status_code}): {upload_resp.text}")

    # Step 3: upload_phase=finish & video_state=PUBLISHED
    description = "\n\n".join(part.strip() for part in (caption, hashtags) if part and part.strip())
    logger.info("Meta Reels Step 3/3: upload_phase=finish (video_id=%s)", video_id)
    finish_resp = requests.post(
        endpoint,
        data={
            "upload_phase": "finish",
            "video_state": "PUBLISHED",
            "video_id": video_id,
            "description": description,
            "access_token": token,
        },
        timeout=60,
    )
    if not finish_resp.ok:
        raise RuntimeError(f"Meta Step 3 failed ({finish_resp.status_code}): {finish_resp.text}")
    return {
        "status": "published",
        "video_id": video_id,
        "finish_response": finish_resp.json(),
    }


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "raw_dir": str(RAW_DIR),
        "clean_dir": str(CLEAN_DIR),
        "chrome_profile": str(CHROME_USER_DATA_DIR),
    }


@app.get("/check-fb-token")
async def api_check_fb_token() -> dict:
    try:
        return await asyncio.to_thread(check_facebook_token)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/publish-reel")
async def api_publish_reel(req: PublishReelRequest) -> dict:
    try:
        return await asyncio.to_thread(
            publish_reel_to_facebook,
            Path(req.video_path),
            req.caption,
            req.hashtags,
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("Facebook Reels publish failed")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/run-video-pipeline")
async def run_video_pipeline(req: VideoPipelineRequest) -> dict:
    """Generate 1 single 720p 10s 9:16 video on Google Flow and remove its watermark."""
    async with _pipeline_lock:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"porch_usa_{stamp}.mp4"
        raw_path = RAW_DIR / filename
        clean_path = CLEAN_DIR / filename

        try:
            async with async_playwright() as pw:
                context = await _launch_persistent_browser(pw)
                try:
                    await generate_video_with_google_flow(context, req.video_prompt, raw_path)
                    if not raw_path.exists() or raw_path.stat().st_size < 100_000:
                        raise RuntimeError(f"Mandatory raw MP4 download missing or invalid: {raw_path}")

                    watermark_method = "cli"
                    cli_ok = await asyncio.to_thread(try_cli_watermark_removal, raw_path, clean_path)
                    if not cli_ok:
                        watermark_method = "browser"
                        await remove_watermark_via_browser(context, raw_path, clean_path)
                    if not clean_path.exists() or clean_path.stat().st_size < 100_000:
                        raise RuntimeError(f"Clean MP4 output missing or invalid after watermark removal: {clean_path}")
                finally:
                    try:
                        await context.close()
                    except Exception:  # noqa: BLE001
                        pass

            file_size_bytes = clean_path.stat().st_size
            result = {
                "status": "ok",
                "filename": filename,
                "raw_video_path": str(raw_path),
                "clean_video_path": str(clean_path),
                "container_video_path": f"/files/output/clean/{filename}",
                "file_size_bytes": file_size_bytes,
                "watermark_method": watermark_method,
            }

            if req.publish_directly:
                result["publish"] = await asyncio.to_thread(
                    publish_reel_to_facebook,
                    clean_path,
                    req.caption,
                    req.hashtags,
                )

            return result
        except Exception as exc:  # noqa: BLE001
            logger.exception("Video pipeline failed")
            raise HTTPException(status_code=500, detail=str(exc)) from exc


def _parse_cli_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Porch USA Reels Worker & Local Uploader")
    parser.add_argument("--check-fb", action="store_true", help="Diagnose FB_PAGE_ID & FB_PAGE_ACCESS_TOKEN permissions")
    parser.add_argument("--publish", type=str, help="Directly publish a cleaned MP4 file to Facebook Reels")
    parser.add_argument("--caption", type=str, default="", help="Reel caption when using --publish")
    parser.add_argument("--hashtags", type=str, default="", help="Reel hashtags when using --publish")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli_args()
    if args.check_fb:
        import json

        print(json.dumps(check_facebook_token(), indent=2))
        sys.exit(0)
    if args.publish:
        res = publish_reel_to_facebook(Path(args.publish), args.caption, args.hashtags)
        print(res)
        sys.exit(0)

    uvicorn.run(
        app,
        host=os.getenv("WORKER_HOST", "0.0.0.0"),
        port=int(os.getenv("WORKER_PORT", "8000")),
    )
