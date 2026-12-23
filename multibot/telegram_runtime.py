"""Small shared helper for keeping Telegram update dispatch responsive."""
import asyncio
import hashlib

MAX_BACKGROUND_TASKS = 3


def background_handler(handler, task_name):
    """Schedule one long handler as an Application-owned task and return immediately.

    Identical in-flight actions from the same Telegram user are de-duplicated.
    Application.create_task tracks the coroutine through graceful shutdown and
    forwards unexpected exceptions to the application's registered error handlers.
    """
    if not callable(handler) or not isinstance(task_name, str) or not task_name:
        raise ValueError("A coroutine handler and stable task name are required.")

    async def dispatch(update, context):
        application = context.application
        active = application.bot_data.setdefault("_mythveil_background_tasks", set())
        semaphore = application.bot_data.get("_mythveil_background_semaphore")
        if semaphore is None:
            semaphore = asyncio.Semaphore(MAX_BACKGROUND_TASKS)
            application.bot_data["_mythveil_background_semaphore"] = semaphore
        query = getattr(update, "callback_query", None)
        user = getattr(update, "effective_user", None)
        user_id = str(getattr(user, "id", "unknown"))
        message = getattr(update, "effective_message", None)
        request_text = (
            str(getattr(query, "data", "") or "")
            if query is not None
            else str(getattr(message, "text", "") or "")
        )
        fingerprint = hashlib.sha256(request_text.encode("utf-8")).hexdigest()[:16]
        token = (task_name, user_id, fingerprint)
        if token in active:
            if query is not None:
                await query.answer("This action is already running.", show_alert=False)
            elif message is not None:
                await message.reply_text("This request is already running. Please wait for its result.")
            return
        active.add(token)

        async def run():
            try:
                async with semaphore:
                    await handler(update, context)
            finally:
                active.discard(token)

        try:
            application.create_task(run(), update=update)
        except Exception:
            active.discard(token)
            raise

    return dispatch
