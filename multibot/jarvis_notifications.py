"""Jarvis-owned incident and Admin notification delivery loop."""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from telegram import InlineKeyboardButton, InlineKeyboardMarkup

ROOT = Path(__file__).resolve().parents[1]
MULTIBOT_ROOT = ROOT / "multibot"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

async def _jarvis_monitor_without_orphaned_thread(monitor_once):
    """Wait for the worker thread to finish before allowing event-loop shutdown."""
    worker = asyncio.create_task(asyncio.to_thread(monitor_once))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # Cancelling asyncio.to_thread does not stop its OS thread. Keep the
        # loop alive until that thread returns, or it can call a closed loop.
        try:
            await asyncio.shield(worker)
        except Exception as worker_error:
            print("Jarvis monitor shutdown warning:",
                  type(worker_error).__name__, str(worker_error)[:160], flush=True)
        raise


async def admin_notification_loop(application, admin_module):
    import sys
    sys.path.insert(0, str(MULTIBOT_ROOT))
    import bridge as multibot_bridge

    sys.path.insert(0, str(MULTIBOT_ROOT))
    from multibot import jarvis_operations as mythveil_jarvis_operations

    while True:
        try:
            try:
                for registration in admin_module.registration_pending_rows(limit=10):
                    username = ("@" + registration["bot_username"]) if registration.get("bot_username") else "(username unavailable)"
                    message = (
                        "NEW CREATOR BOT REGISTRATION — APPROVAL REQUIRED\n\n"
                        f"Name: {registration['display_name']}\n"
                        f"Bot: {username}\n"
                        f"Telegram bot ID: {registration['bot_id']}\n"
                        "The token was verified with Telegram and saved in a protected pending file. "
                        "The bot is OFF and has no production or YouTube permissions until configured."
                    )
                    keyboard = admin_module.InlineKeyboardMarkup([[
                        admin_module.InlineKeyboardButton("Approve registration", callback_data=f"reg:approve:{registration['registration_id']}"),
                        admin_module.InlineKeyboardButton("Deny", callback_data=f"reg:deny:{registration['registration_id']}")
                    ]])
                    try:
                        await application.bot.send_message(
                            chat_id=admin_module.OWNER_ID, text=message, reply_markup=keyboard
                        )
                        admin_module.registration_mark_notified(registration["registration_id"])
                    except Exception as notification_error:
                        print("Creator registration notification failed:", type(notification_error).__name__, flush=True)
                        await asyncio.sleep(2)
            except Exception as registration_error:
                print("Creator registration monitor error:", type(registration_error).__name__, flush=True)
            try:
                snapshot = await _jarvis_monitor_without_orphaned_thread(mythveil_jarvis_operations.monitor_once)
                jarvis_alerts = mythveil_jarvis_operations.claim_alerts(limit=10)
                for alert in jarvis_alerts:
                    diagnostic = json.loads(alert["diagnostic_json"])
                    diagnostic_text = "\n".join(
                        f"{key}: {str(value).replace(chr(92) + 'n', chr(10))}"
                        for key, value in diagnostic.items()
                    )
                    message = (
                        "MYTHVEIL JARVIS ALERT\n\n"
                        f"Event: {alert['event_id']}\n"
                        f"Creator: {alert.get('creator_id') or 'SYSTEM'}\n"
                        f"Component: {alert['component']}\n"
                        f"Phase: {alert['phase']}\n"
                        f"Severity: {alert['severity']}\n"
                        f"Status: {alert['status']}\n"
                        f"Summary: {alert['summary']}\n"
                        f"Sanitized diagnostic:\n{diagnostic_text}\n\n"
                    )
                    rows = []
                    if alert.get("proposal_id") and alert.get("patch_sha256"):
                        message += (
                            "PREPARED REPAIR\n"
                            f"{alert['proposal_title']}\n"
                            f"{alert['proposal_explanation']}\n"
                            "Approve applies only this registered, hash-bound repair.\n\n"
                        )
                        rows.append([admin_module.InlineKeyboardButton(
                            "Approve & apply repair",
                            callback_data=f"jrv:apply:{alert['proposal_id']}:{alert['patch_sha256'][:12]}"
                        )])
                    elif diagnostic.get("category") == "runtime_process" and diagnostic.get("component") == "jarvis":
                        message += (
                            "JARVIS-OWNED RECOVERY\n"
                            "Jarvis is the sole runtime owner. Creator workers may be dormant while idle; "
                            "their absence as separate Android processes is expected. "
                            "Do not launch standalone Creator or Supervisor processes.\n\n"
                        )
                    elif diagnostic.get("category") == "runtime_process":
                        message += (
                            "LEGACY PROCESS SIGNAL\n"
                            "Standalone Creator/Supervisor process counts are no longer authoritative. "
                            "Jarvis verifies the unified runtime heartbeat and owns recovery.\n\n"
                        )
                    else:
                        message += "No registered tested repair is available for this event. Jarvis will not invent or apply an unverified change.\n\n"
                    message += "This alert is informational until Jarvis verifies the process state. Do not manually duplicate or restart the affected service."
                    rows.append([admin_module.InlineKeyboardButton(
                        "I'll handle it — keep incident open",
                        callback_data=f"jrv:ack:{alert['event_id']}"
                    )])
                    rows.append([admin_module.InlineKeyboardButton(
                        "Verify technical recovery",
                        callback_data=f"jrv:verify:{alert['event_id']}"
                    )])
                    keyboard = admin_module.InlineKeyboardMarkup(rows)
                    try:
                        await application.bot.send_message(
                            chat_id=admin_module.OWNER_ID, text=message[:3900], reply_markup=keyboard
                        )
                        mythveil_jarvis_operations.mark_alert(alert["alert_id"])
                    except Exception as send_error:
                        mythveil_jarvis_operations.mark_alert(alert["alert_id"], str(send_error))
            except Exception as jarvis_error:
                print("Jarvis monitor error:", type(jarvis_error).__name__, str(jarvis_error)[:180])

            support_items = multibot_bridge.claim_support_admin_notifications(limit=10)
            video_recovery_items = []
            for item in support_items:
                incident_id = item["incident_id"]
                jarvis_event_id, _ = mythveil_jarvis_operations.record_event(
                    item["creator_id"], "multibot/bridge.py", item["phase"],
                    "creator_incident", item["summary"],
                    {"category": "creator_incident", "phase": item["phase"],
                     "component": item["source"],
                     "exception_type": item.get("error_type") or ""},
                    source_incident_id=incident_id,
                )
                with mythveil_jarvis_operations.connect() as jarvis_db:
                    jarvis_row = jarvis_db.execute(
                        """SELECT e.severity,e.status,p.proposal_id,p.title,p.explanation,p.patch_sha256
                           FROM jarvis_events e LEFT JOIN jarvis_proposals p ON p.proposal_id=(
                             SELECT p2.proposal_id FROM jarvis_proposals p2
                             WHERE p2.event_id=e.event_id AND p2.status='awaiting_approval'
                               AND p2.expires_at>? ORDER BY p2.created_at DESC LIMIT 1
                           ) WHERE e.event_id=?""",
                        (time.time(), jarvis_event_id)
                    ).fetchone()
                jarvis_status = (
                    f"{jarvis_event_id} | {jarvis_row['severity']} | {jarvis_row['status']}"
                    if jarvis_row else f"{jarvis_event_id} | recorded"
                )

                # Recovery failures are job-scoped and can arrive in bursts across
                # multiple retained jobs. Keep every incident and its owner actions,
                # but deliver the batch as one Admin digest instead of one Telegram
                # message per failed job. Other support incidents remain individual.
                if item.get("phase") in {
                    "video_production_recovery",
                    "jarvis_video_production_recovery",
                }:
                    video_recovery_items.append({
                        "item": item,
                        "event_id": jarvis_event_id,
                        "jarvis_status": jarvis_status,
                        "jarvis_row": dict(jarvis_row) if jarvis_row else None,
                    })
                    continue

                rows = []
                if jarvis_row and jarvis_row["proposal_id"] and jarvis_row["patch_sha256"]:
                    rows.append([admin_module.InlineKeyboardButton(
                        "Approve & apply Jarvis repair",
                        callback_data=f"jrv:apply:{jarvis_row['proposal_id']}:{jarvis_row['patch_sha256'][:12]}"
                    )])
                rows.append([admin_module.InlineKeyboardButton(
                    "I'll handle it — keep incident open",
                    callback_data=f"jrv:ack:{jarvis_event_id}"
                )])
                rows.append([admin_module.InlineKeyboardButton(
                    "Verify technical recovery",
                    callback_data=f"jrv:verify:{jarvis_event_id}"
                )])
                keyboard = admin_module.InlineKeyboardMarkup(rows)
                message = (
                    "MYTHVEIL SUPPORT INCIDENT\n\n"
                    f"Incident: {incident_id}\n"
                    f"Jarvis: {jarvis_status}\n"
                    f"Creator: {item.get('display_name') or item['creator_id']} "
                    f"({item['creator_id']})\n"
                    f"Creator ID: {item['creator_id']}\n"
                    f"Job: {item.get('job_id') or 'Not supplied'}\n"
                    f"Phase: {item['phase']}\n"
                    f"Source: {item['source']}\n"
                    f"Summary: {item['summary']}\n"
                    f"Error type: {item.get('error_type') or 'Not supplied'}\n"
                    f"Technical details:\n{mythveil_jarvis_operations.sanitize_diagnostic({'message': item.get('error_detail') or 'No additional details'})['message']}"
                )
                if jarvis_row and jarvis_row["proposal_id"]:
                    message += (
                        f"\nPROPOSED REPAIR\n{jarvis_row['title']}\n"
                        f"{jarvis_row['explanation']}\n"
                        "Approve applies only this exact registered repair."
                    )

                try:
                    await application.bot.send_message(
                        chat_id=admin_module.OWNER_ID, text=message[:3900],
                        reply_markup=keyboard
                    )
                    multibot_bridge.mark_support_admin_notification(
                        item["notification_id"]
                    )
                except Exception as exc:
                    multibot_bridge.mark_support_admin_notification(
                        item["notification_id"], str(exc)
                    )

            if video_recovery_items:
                digest_parts = [
                    "MYTHVEIL VIDEO RECOVERY DIGEST",
                    f"{len(video_recovery_items)} separate recovery incident(s) are grouped below. "
                    "Each remains open; this digest does not mark any job recovered.",
                ]
                digest_rows = []
                for index, entry in enumerate(video_recovery_items, 1):
                    item = entry["item"]
                    event_id = entry["event_id"]
                    jarvis_row = entry["jarvis_row"]
                    safe_summary = mythveil_jarvis_operations.sanitize_diagnostic({
                        "message": item.get("summary") or "Automatic video recovery failed."
                    })["message"]
                    display_name = str(
                        item.get("display_name") or item["creator_id"]
                    )[:32]
                    error_type = str(item.get("error_type") or "Recovery failure")[:40]
                    digest_parts.append(
                        f"{index}. {display_name} ({item['creator_id']})\n"
                        f"Job: {item.get('job_id') or 'Not supplied'} | "
                        f"Incident: {item['incident_id']}\n"
                        f"Jarvis: {event_id}\n"
                        f"{error_type}: {safe_summary[:120]}"
                    )
                    if jarvis_row and jarvis_row.get("proposal_id") and jarvis_row.get("patch_sha256"):
                        digest_rows.append([admin_module.InlineKeyboardButton(
                            f"Apply repair #{index}",
                            callback_data=f"jrv:apply:{jarvis_row['proposal_id']}:{jarvis_row['patch_sha256'][:12]}"
                        )])
                    digest_rows.append([
                        admin_module.InlineKeyboardButton(
                            f"Keep #{index} open",
                            callback_data=f"jrv:ack:{event_id}"
                        ),
                        admin_module.InlineKeyboardButton(
                            f"Verify #{index}",
                            callback_data=f"jrv:verify:{event_id}"
                        ),
                    ])
                digest_message = "\n\n".join(digest_parts)
                try:
                    await application.bot.send_message(
                        chat_id=admin_module.OWNER_ID,
                        text=digest_message[:3900],
                        reply_markup=admin_module.InlineKeyboardMarkup(digest_rows),
                    )
                except Exception as digest_error:
                    for entry in video_recovery_items:
                        multibot_bridge.mark_support_admin_notification(
                            entry["item"]["notification_id"], str(digest_error)
                        )
                else:
                    for entry in video_recovery_items:
                        multibot_bridge.mark_support_admin_notification(
                            entry["item"]["notification_id"]
                        )

            recovery_updates = multibot_bridge.claim_support_admin_updates(limit=10)
            for item in recovery_updates:
                try:
                    details = json.loads(item.get("details") or "{}")
                    detail_text = "\n".join(
                        f"{key}: {str(value)[:500]}"
                        for key, value in details.items()
                    ) if isinstance(details, dict) else str(details)[:1500]
                    message = (
                        "MYTHVEIL JARVIS RECOVERY REPORT\n\n"
                        f"Creator: {item.get('display_name') or item['creator_id']} ({item['creator_id']})\n"
                        f"Job: {item.get('job_id') or 'Not supplied'}\n"
                        f"Incident: {item.get('incident_id') or 'Not supplied'}\n"
                        f"Result: {item['summary']}\n"
                        f"Details:\n{detail_text or 'No additional details.'}"
                    )
                    await application.bot.send_message(chat_id=admin_module.OWNER_ID, text=message[:3900])
                    multibot_bridge.mark_support_admin_update(item["update_id"])
                except Exception as update_error:
                    multibot_bridge.mark_support_admin_update(
                        item["update_id"], str(update_error)
                    )

            items = multibot_bridge.claim_notifications(limit=10)
            for item in items:
                aid = item["approval_id"]
                keyboard = admin_module.InlineKeyboardMarkup([[
                    admin_module.InlineKeyboardButton("Approve", callback_data=f"mb:approve:{aid}"),
                    admin_module.InlineKeyboardButton("Deny", callback_data=f"mb:deny:{aid}")
                ]])
                message = (
                    "NEW CREATOR ACCESS REQUEST\n\n"
                    f"Creator: {item.get('display_name') or item['creator_id']}\n"
                    f"Creator ID: {item['creator_id']}\n"
                    f"Niche: {item.get('niche') or 'Not specified'}\n"
                    f"Telegram user: {item.get('requester_user_id') or 'Unknown'}\n"
                    f"Details: {item.get('details') or ''}\n\n"
                    "Choose Approve to assign a video quota, or Deny."
                )
                try:
                    await application.bot.send_message(
                        chat_id=admin_module.OWNER_ID, text=message[:3500],
                        reply_markup=keyboard
                    )
                    multibot_bridge.notification_sent(item["notification_id"])
                except Exception as exc:
                    multibot_bridge.notification_failed(
                        item["notification_id"], str(exc)
                    )
                    await asyncio.sleep(5)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("Admin notification loop error:", str(exc)[:200])
        await asyncio.sleep(3)

