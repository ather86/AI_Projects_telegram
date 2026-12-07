import os
import sys
import logging
import asyncio
import subprocess
import psutil
from pynvml import *
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, BotCommand
from telegram.ext import ApplicationBuilder, ContextTypes, CommandHandler, CallbackQueryHandler, MessageHandler, filters

# --- Configuration ---
def load_local_env_file(env_path: str) -> None:
    """Load simple KEY=VALUE pairs from a local .env file into process env."""
    if not os.path.exists(env_path):
        print(f"Warning: .env file not found at {env_path}")
        return

    try:
        with open(env_path, "r", encoding="utf-8") as env_file:
            for raw_line in env_file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except Exception as error:
        print(f"Warning: Failed to load .env file at {env_path}: {error}")

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT_DIR = ROOT_DIR
load_local_env_file(os.path.join(ROOT_DIR, ".env"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - [ManagerBot] - %(message)s",
    stream=sys.stdout,
)
# httpx logs every request URL, which contains the bot token. Keep it quiet.
logging.getLogger("httpx").setLevel(logging.WARNING)

MANAGER_BOT_TOKEN = os.getenv("MANAGER_BOT_TOKEN", "").strip()
BOT_TOKEN = MANAGER_BOT_TOKEN or os.getenv("BOT_TOKEN", "").strip()
admin_chat_raw = os.getenv("ADMIN_CHAT_ID", "")
ADMIN_CHAT_ID = int(admin_chat_raw) if admin_chat_raw.isdigit() else None

if not BOT_TOKEN or not ADMIN_CHAT_ID:
    logging.critical("FATAL: BOT_TOKEN or ADMIN_CHAT_ID is not configured. Exiting.")
    sys.exit(1)

if not MANAGER_BOT_TOKEN:
    logging.warning("MANAGER_BOT_TOKEN is not set. Manager is using BOT_TOKEN; this can conflict with telegram_gate.py. Set MANAGER_BOT_TOKEN in .env for stable dual-bot operation.")

TOKEN_SOURCE = "MANAGER_BOT_TOKEN" if MANAGER_BOT_TOKEN else "BOT_TOKEN"

# --- Process Management ---
def run_script(script_name):
    """Runs a batch script from the 'scripts' directory."""
    script_path = os.path.join(ROOT_DIR, "scripts", script_name)
    if not os.path.exists(script_path):
        logging.error(f"Script not found: {script_path}")
        return False
    try:
        # Use CREATE_NEW_CONSOLE to run the script in a new window
        # that is detached from the manager bot's process.
        subprocess.Popen(f'cmd /c start "{script_name}" "{script_path}"', shell=True, creationflags=subprocess.CREATE_NEW_CONSOLE)
        logging.info(f"Successfully executed {script_name}")
        return True
    except Exception as e:
        logging.error(f"Failed to execute {script_name}: {e}")
        return False

SERVICE_MARKERS = ("telegram_gate", "comfyui", "studio_bot")


def stop_services() -> int:
    """Kill the gate bot and ComfyUI python processes, but never this manager bot."""
    my_pid = os.getpid()
    protected = {my_pid}
    try:
        protected.update(p.pid for p in psutil.Process(my_pid).parents())
    except Exception:
        pass
    killed = 0
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if proc.info["pid"] in protected:
                continue
            name = (proc.info["name"] or "").lower()
            if not name.startswith("python"):
                continue
            cmd = " ".join(proc.info["cmdline"] or []).lower()
            if "manager_bot" in cmd:
                continue
            if any(marker in cmd for marker in SERVICE_MARKERS):
                proc.kill()
                killed += 1
                logging.info(f"Killed service process pid={proc.info['pid']}: {cmd[:120]}")
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return killed


def start_services() -> bool:
    """Start ComfyUI and the gate bot (not the manager bot, which is already running)."""
    ok = run_script("start_comfyui.bat")
    ok = run_script("start_telegram_bot.bat") and ok
    return ok


def get_cpu_temperature():
    """Get CPU temperature from system. Returns None if unavailable."""
    try:
        temps = psutil.sensors_temperatures()
        if not temps:
            return None

        # Try common CPU temperature sensor names
        for sensor_name in ['coretemp', 'k10temp', 'zenpower', 'acpitz']:
            if sensor_name in temps:
                return temps[sensor_name][0].current

        # If no specific sensor found, try the first one
        first_sensor = next(iter(temps.values()), None)
        if first_sensor:
            return first_sensor[0].current
        return None
    except Exception as e:
        logging.debug(f"Could not get CPU temperature: {e}")
        return None

def get_gpu_temperature():
    """Get GPU temperature from NVIDIA GPU."""
    try:
        nvmlInit()
        handle = nvmlDeviceGetHandleByIndex(0)
        gpu_temp = nvmlDeviceGetTemperature(handle, NVML_TEMPERATURE_GPU)
        nvmlShutdown()
        return gpu_temp
    except Exception as e:
        logging.debug(f"Could not get GPU temperature: {e}")
        return None

def run_kite_script(script_name: str) -> tuple[bool, str]:
    """Run kite_portfolio lifecycle scripts (PID-based, Elina-style)."""
    kite_scripts = r"E:\AI\ai_trading\kite_portfolio\scripts"
    script_path = os.path.join(kite_scripts, script_name)
    if not os.path.exists(script_path):
        logging.error(f"Kite script not found: {script_path}")
        return False, f"Missing {script_path}"
    try:
        result = subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                script_path,
            ],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        out = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        ok = result.returncode == 0
        logging.info(f"kite script {script_name} rc={result.returncode}")
        return ok, out or ("OK" if ok else "failed")
    except Exception as e:
        logging.error(f"Failed kite script {script_name}: {e}")
        return False, str(e)


async def start_kite_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    await update.effective_message.reply_text("Starting kite_portfolio Telegram bridge...")
    ok, out = await asyncio.to_thread(run_kite_script, "start-kite-telegram.ps1")
    await update.effective_message.reply_text(("OK\n" if ok else "Failed\n") + out[:3500])


async def stop_kite_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    await update.effective_message.reply_text("Stopping kite_portfolio Telegram bridge...")
    ok, out = await asyncio.to_thread(run_kite_script, "stop-kite-telegram.ps1")
    await update.effective_message.reply_text(("OK\n" if ok else "Failed\n") + out[:3500])


async def restart_kite_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    await update.effective_message.reply_text("Restarting kite_portfolio Telegram bridge...")
    ok, out = await asyncio.to_thread(run_kite_script, "restart-kite-telegram.ps1")
    await update.effective_message.reply_text(("OK\n" if ok else "Failed\n") + out[:3500])


async def kite_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    pid_file = os.path.join(os.environ.get("LOCALAPPDATA", ""), "kite_portfolio", "kite-telegram.pid")
    if not os.path.exists(pid_file):
        await update.effective_message.reply_text("kite Telegram: STOPPED (no pid file)")
        return
    try:
        with open(pid_file, encoding="utf-8") as handle:
            pid = int(handle.read().strip())
    except Exception:
        await update.effective_message.reply_text("kite Telegram: unknown (bad pid file)")
        return
    alive = psutil.pid_exists(pid)
    await update.effective_message.reply_text(
        f"kite Telegram: {'RUNNING' if alive else 'STOPPED'}\npid={pid}\npid_file={pid_file}"
    )


# --- Telegram Command Handlers ---
async def start_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Starts the full application stack."""
    logging.info("Received /start_service command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /start_service from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("🚀 Starting ComfyUI and the main bot...")
    if start_services():
        await update.effective_message.reply_text("✅ Start commands sent. ComfyUI may take ~30s to come up.")
    else:
        await update.effective_message.reply_text("⚠️ Failed to start services. Check logs.")

async def stop_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Stops the full application stack."""
    logging.info("Received /stop_service command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /stop_service from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("🛑 Stopping all services...")
    killed = await asyncio.to_thread(stop_services)
    await update.effective_message.reply_text(f"✅ Stopped {killed} service process(es). Manager bot is still running.")

async def restart_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Restarts the full application stack."""
    logging.info("Received /restart_service command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /restart_service from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("🔄 Stopping services for restart...")
    killed = await asyncio.to_thread(stop_services)
    await update.effective_message.reply_text(f"Stopped {killed} process(es). Waiting 10s...")
    await asyncio.sleep(10)

    await update.effective_message.reply_text("🚀 Starting services again...")
    if start_services():
        await update.effective_message.reply_text("✅ Services restarted.")
    else:
        await update.effective_message.reply_text("⚠️ Failed to start services after restart. Check logs.")

# --- PC Control Commands ---
POWER_DELAY_S = 30
SHUTDOWN_EXE = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32", "shutdown.exe")

async def restart_pc_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Restarts the host machine."""
    logging.info("Received /restart_pc command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /restart_pc from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("💻 Restarting the PC...")
    try:
        subprocess.run([SHUTDOWN_EXE, "/r", "/f", "/t", str(POWER_DELAY_S)], check=True)
        await update.effective_message.reply_text(f"PC is restarting in {POWER_DELAY_S} seconds. Use ❌ Cancel shutdown to abort.")
    except Exception as e:
        logging.error(f"Failed to restart PC: {e}")
        await update.effective_message.reply_text("⚠️ Failed to restart PC. Check logs.")

async def sleep_pc_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Puts the host machine to sleep."""
    logging.info("Received /sleep_pc command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /sleep_pc from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("💤 Putting the PC to sleep...")
    try:
        # Using rundll32 to put the system to sleep
        subprocess.run(["rundll32.exe", "powrprof.dll,SetSuspendState", "0,1,0"], check=True)
    except Exception as e:
        logging.error(f"Failed to put PC to sleep: {e}")
        await update.effective_message.reply_text("⚠️ Failed to put PC to sleep. Check logs.")

async def shutdown_pc_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Shuts down the host machine."""
    logging.info("Received /shutdown_pc command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /shutdown_pc from {update.effective_chat.id}")
        return
    await update.effective_message.reply_text("🔌 Shutting down the PC...")
    try:
        subprocess.run([SHUTDOWN_EXE, "/s", "/f", "/t", str(POWER_DELAY_S)], check=True)
        await update.effective_message.reply_text(f"PC is shutting down in {POWER_DELAY_S} seconds. Use ❌ Cancel shutdown to abort.")
    except Exception as e:
        logging.error(f"Failed to shut down PC: {e}")
        await update.effective_message.reply_text("⚠️ Failed to shut down PC. Check logs.")

# --- System Monitoring Commands ---
async def system_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Gets the current system status (CPU/RAM/Temperature)."""
    logging.info("Received /system_status command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /system_status from {update.effective_chat.id}")
        return

    cpu_usage = psutil.cpu_percent(interval=1)
    ram = psutil.virtual_memory()
    ram_usage = ram.percent
    cpu_temp = get_cpu_temperature()
    gpu_temp = get_gpu_temperature()

    status_text = (
        f"🖥️ **System Status**\n"
        f"CPU Usage: {cpu_usage}%\n"
        f"RAM Usage: {ram_usage}%\n"
    )

    if cpu_temp is not None:
        temp_icon = "🔥" if cpu_temp > 88 else "❄️" if cpu_temp < 40 else "🌡️"
        status_text += f"{temp_icon} CPU Temp: {cpu_temp}°C\n"

    if gpu_temp is not None:
        temp_icon = "🔥" if gpu_temp > 88 else "❄️" if gpu_temp < 40 else "🌡️"
        status_text += f"{temp_icon} GPU Temp: {gpu_temp}°C\n"

    await update.effective_message.reply_text(status_text, parse_mode='Markdown')

async def system_temps_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Shows detailed system temperature information with health status."""
    logging.info("Received /system_temps command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /system_temps from {update.effective_chat.id}")
        return

    cpu_temp = get_cpu_temperature()
    gpu_temp = get_gpu_temperature()
    alert_threshold = 88

    temps_text = "🌡️ **System Temperatures**\n\n"

    if cpu_temp is not None:
        status = "🔥 **CRITICAL**" if cpu_temp > alert_threshold else "⚠️ **WARNING**" if cpu_temp > 75 else "✅ **NORMAL**"
        temps_text += f"CPU Temp: {cpu_temp}°C - {status}\n"
    else:
        temps_text += f"CPU Temp: Not available\n"

    if gpu_temp is not None:
        status = "🔥 **CRITICAL**" if gpu_temp > alert_threshold else "⚠️ **WARNING**" if gpu_temp > 75 else "✅ **NORMAL**"
        temps_text += f"GPU Temp: {gpu_temp}°C - {status}\n"
    else:
        temps_text += f"GPU Temp: Not available\n"

    temps_text += f"\n⚠️ Alert Threshold: {alert_threshold}°C\n"
    temps_text += "📊 Alerts are sent when temperature exceeds threshold."

    await update.effective_message.reply_text(temps_text, parse_mode='Markdown')

async def list_processes_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Lists the top 10 running processes by memory usage."""
    logging.info("Received /list_processes command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /list_processes from {update.effective_chat.id}")
        return

    processes = sorted(psutil.process_iter(['pid', 'name', 'memory_percent']), key=lambda p: p.info['memory_percent'], reverse=True)
    
    process_text = "📋 **Top 10 Processes by Memory**\n"
    for p in processes[:10]:
        process_text += f"- `{p.info['pid']}`: {p.info['name']} ({p.info['memory_percent']:.2f}%)\n"
        
    await update.effective_message.reply_text(process_text, parse_mode='Markdown')

def get_log_tail(log_path, lines=20):
    """Reads the last N lines from a log file."""
    if not os.path.exists(log_path):
        return f"Log file not found: {os.path.basename(log_path)}"
    try:
        with open(log_path, 'r', encoding='utf-8') as f:
            # Read all lines and return the last 'lines' lines
            lines_content = f.readlines()
            return "".join(lines_content[-lines:])
    except Exception as e:
        return f"Error reading log file {os.path.basename(log_path)}: {e}"

async def get_logs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Gets the last 20 lines from the manager and gate logs."""
    logging.info("Received /get_logs command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /get_logs from {update.effective_chat.id}")
        return

    manager_log_path = os.path.join(ROOT_DIR, "manager_bot_log.txt")
    gate_log_path = os.path.join(ROOT_DIR, "telegram_gate_log.txt")

    manager_log_tail = get_log_tail(manager_log_path)
    gate_log_tail = get_log_tail(gate_log_path)

    await update.effective_message.reply_text(f"**Manager Log**\n```\n{manager_log_tail}\n```", parse_mode='Markdown')
    await update.effective_message.reply_text(f"**Telegram Gate Log**\n```\n{gate_log_tail}\n```", parse_mode='Markdown')

# --- Advanced System Control ---
async def disk_usage_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Checks the disk usage of the system."""
    logging.info("Received /disk_usage command.")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /disk_usage from {update.effective_chat.id}")
        return

    partitions = psutil.disk_partitions()
    usage_text = "💾 **Disk Usage**\n"
    for p in partitions:
        if 'fixed' in p.opts:
            usage = psutil.disk_usage(p.mountpoint)
            usage_text += (
                f"**{p.device} ({p.mountpoint})**\n"
                f"  Total: {usage.total / (1024**3):.2f} GB\n"
                f"  Used: {usage.used / (1024**3):.2f} GB ({usage.percent}%)\n"
                f"  Free: {usage.free / (1024**3):.2f} GB\n"
            )
    await update.effective_message.reply_text(usage_text, parse_mode='Markdown')

async def kill_process_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Kills a process by its ID."""
    logging.info(f"Received /kill command with args: {context.args}")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /kill from {update.effective_chat.id}")
        return

    if not context.args:
        await update.effective_message.reply_text("Usage: /kill <process_id>")
        return

    try:
        pid = int(context.args[0])
        process = psutil.Process(pid)
        process.kill()
        await update.effective_message.reply_text(f"✅ Process {pid} ({process.name()}) has been terminated.")
    except psutil.NoSuchProcess:
        await update.effective_message.reply_text(f"⚠️ Process with ID {pid} not found.")
    except (ValueError, IndexError):
        await update.effective_message.reply_text("⚠️ Invalid Process ID. Please provide a number.")
    except Exception as e:
        logging.error(f"Failed to kill process {pid}: {e}")
        await update.effective_message.reply_text(f"⚠️ Failed to kill process {pid}. Check logs.")

async def get_file_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Sends a file from the server."""
    logging.info(f"Received /get_file command with args: {context.args}")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /get_file from {update.effective_chat.id}")
        return

    if not context.args:
        await update.effective_message.reply_text("Usage: /get_file <path/to/file>")
        return

    file_path_str = " ".join(context.args)
    # Security: Prevent path traversal attacks
    safe_path = os.path.abspath(os.path.join(ROOT_DIR, file_path_str))
    if not safe_path.startswith(ROOT_DIR):
        await update.effective_message.reply_text("⚠️ Access denied. You can only access files within the project directory.")
        return

    if not os.path.exists(safe_path) or not os.path.isfile(safe_path):
        await update.effective_message.reply_text("⚠️ File not found.")
        return

    try:
        await update.effective_message.reply_document(document=open(safe_path, 'rb'))
    except Exception as e:
        logging.error(f"Failed to send file {safe_path}: {e}")
        await update.effective_message.reply_text("⚠️ Failed to send file. It might be too large or inaccessible.")

async def exec_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Executes a shell command."""
    logging.info(f"Received /exec command with args: {context.args}")
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized access to /exec from {update.effective_chat.id}")
        return

    if not context.args:
        await update.effective_message.reply_text("Usage: /exec <command>")
        return

    command = " ".join(context.args)
    await update.effective_message.reply_text(f"Executing: `{command}`")
    try:
        # Using shell=True is a security risk if the input is not trusted.
        # Here we trust the admin user.
        result = subprocess.run(command, shell=True, capture_output=True, text=True, timeout=60)
        output = result.stdout or "No output"
        error = result.stderr or "No error"
        
        response = f"**Output:**\n```\n{output}\n```\n**Error:**\n```\n{error}\n```"
        # Telegram messages have a 4096 character limit
        if len(response) > 4096:
            response = response[:4090] + "\n... (truncated)"
        await update.effective_message.reply_text(response, parse_mode='Markdown')
    except subprocess.TimeoutExpired:
        await update.effective_message.reply_text("⚠️ Command timed out after 60 seconds.")
    except Exception as e:
        logging.error(f"Failed to execute command '{command}': {e}")
        await update.effective_message.reply_text(f"⚠️ Failed to execute command. Check logs.")

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Displays a help message with all available commands."""
    user_id = update.effective_user.id
    logging.info(f"Received /help command from user_id: {user_id}")
    
    admin_id = int(os.getenv("ADMIN_CHAT_ID", 0))
    logging.info(f"Admin ID from .env is: {admin_id}")

    if user_id != admin_id:
        logging.warning(f"Unauthorized user {user_id} tried to use /help command.")
        await update.effective_message.reply_text("You are not authorized to use this bot.")
        return

    help_text = (
        "Service Control Commands\n"
        "/start_service - Starts ComfyUI and the bot.\n"
        "/stop_service - Stops all running services.\n"
        "/restart_service - Restarts all services.\n\n"
        "kite_portfolio Telegram bridge\n"
        "/start_kite - Start portfolio Telegram bot on PC.\n"
        "/stop_kite - Stop portfolio Telegram bot.\n"
        "/restart_kite - Restart portfolio Telegram bot.\n"
        "/kite_status - PID / running state.\n\n"
        "PC Control Commands\n"
        "/restart_pc - Restarts the host machine.\n"
        "/sleep_pc - Puts the host machine to sleep.\n"
        "/shutdown_pc - Shuts down the host machine (30s delay).\n"
        "/lock_pc - Locks the PC.\n"
        "/cancel_shutdown - Cancels a pending shutdown/restart.\n"
        "/screenshot - Sends a screenshot of the PC.\n\n"
        "Tip: /menu opens a button control panel.\n\n"
        "System Monitoring\n"
        "/system_status - Get current CPU, RAM, and temperature status.\n"
        "/system_temps - Show detailed temperature info with health status.\n"
        "/list_processes - List top 10 processes by memory.\n"
        "/get_logs - Fetch recent logs from manager and gate bots.\n"
        "/disk_usage - Show disk usage for all fixed drives.\n\n"
        "Advanced Control\n"
        "/kill <pid> - Terminate a process by its ID.\n"
        "/get_file <path> - Download a file from the project directory.\n"
        "/exec <command> - Execute a shell command (USE WITH CAUTION).\n\n"
        "Main Bot Commands (use your MAIN bot, not this manager bot)\n"
        "/begin - Start the video creation wizard.\n"
        "/cancel - Cancel the current wizard.\n"
        "/status - Show server health status.\n"
        "/style <name> - Set the artistic style.\n"
        "/styles - List available styles.\n"
        "/start - Show the welcome message.\n\n"
        "Temperature Monitoring\n"
        "Alerts sent when CPU or GPU temperature exceeds 88C.\n"
        "Check /system_temps for current temperature status.\n\n"
        "Manager Bot\n"
        "/help - Display this help message."
    )
    await update.effective_message.reply_text(help_text)


async def on_startup(app: ContextTypes.DEFAULT_TYPE) -> None:
    """Logs resolved token source and connected bot identity on startup."""
    me = await app.bot.get_me()
    logging.info(f"Manager token source: {TOKEN_SOURCE}")
    logging.info(f"Manager bot identity: @{me.username} (id={me.id})")
    logging.info(f"Admin chat id: {ADMIN_CHAT_ID}")
    try:
        await app.bot.set_my_commands([
            BotCommand("menu", "Open the PC control panel"),
            BotCommand("system_status", "CPU / RAM / temps"),
            BotCommand("screenshot", "Screenshot of the PC"),
            BotCommand("start_service", "Start ComfyUI + main bot"),
            BotCommand("stop_service", "Stop ComfyUI + main bot"),
            BotCommand("restart_service", "Restart services"),
            BotCommand("lock_pc", "Lock the PC"),
            BotCommand("sleep_pc", "Sleep the PC"),
            BotCommand("restart_pc", "Restart the PC (30s)"),
            BotCommand("shutdown_pc", "Shut down the PC (30s)"),
            BotCommand("cancel_shutdown", "Cancel a pending shutdown"),
            BotCommand("disk_usage", "Disk usage"),
            BotCommand("list_processes", "Top processes"),
            BotCommand("get_logs", "Recent logs"),
            BotCommand("kill", "Kill a process: /kill <pid>"),
            BotCommand("exec", "Run a command: /exec <cmd>"),
            BotCommand("restart_bot", "Restart this manager bot"),
            BotCommand("help", "All commands"),
        ])
        logging.info("Telegram command menu updated.")
    except Exception as e:
        logging.warning(f"Could not set command menu: {e}")


# --- Extra PC controls ---
async def lock_pc_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    try:
        subprocess.run(["rundll32.exe", "user32.dll,LockWorkStation"], check=True)
        await update.effective_message.reply_text("🔒 PC locked.")
    except Exception as e:
        logging.error(f"Failed to lock PC: {e}")
        await update.effective_message.reply_text("⚠️ Failed to lock PC.")


async def cancel_shutdown_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    result = subprocess.run([SHUTDOWN_EXE, "/a"], capture_output=True, text=True)
    if result.returncode == 0:
        await update.effective_message.reply_text("✅ Shutdown/restart cancelled.")
    else:
        await update.effective_message.reply_text("ℹ️ Nothing to cancel (no shutdown pending).")


async def screenshot_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    try:
        from PIL import ImageGrab
        import io
        image = await asyncio.to_thread(ImageGrab.grab, all_screens=True)
        buffer = io.BytesIO()
        image.save(buffer, format="PNG")
        buffer.seek(0)
        await update.effective_message.reply_document(document=buffer, filename="screenshot.png")
    except Exception as e:
        logging.error(f"Screenshot failed: {e}")
        await update.effective_message.reply_text(f"⚠️ Screenshot failed: {e}")


async def restart_bot_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Restarts this manager bot (the watchdog starts it again in a few seconds)."""
    if update.effective_chat.id != ADMIN_CHAT_ID:
        return
    await update.effective_message.reply_text("♻️ Restarting the manager bot... back in ~10 seconds.")
    logging.info("Restart requested via Telegram.")
    asyncio.get_running_loop().call_later(1.0, lambda: os._exit(0))


# --- Button menu ---
MENU_BUTTON_TEXT = "📋 Menu"

# action key -> (button label, handler, needs confirmation)
ACTIONS = {
    "start_service":   ("🚀 Start services",   start_service_command,   False),
    "stop_service":    ("🛑 Stop services",    stop_service_command,    True),
    "restart_service": ("🔄 Restart services", restart_service_command, True),
    "system_status":   ("📊 Status",           system_status_command,   False),
    "system_temps":    ("🌡 Temps",            system_temps_command,    False),
    "disk_usage":      ("💾 Disk",             disk_usage_command,      False),
    "list_processes":  ("📋 Top processes",    list_processes_command,  False),
    "get_logs":        ("📜 Logs",             get_logs_command,        False),
    "screenshot":      ("🖼 Screenshot",       screenshot_command,      False),
    "lock_pc":         ("🔒 Lock",             lock_pc_command,         False),
    "sleep_pc":        ("💤 Sleep",            sleep_pc_command,        True),
    "restart_pc":      ("🔁 Restart PC",       restart_pc_command,      True),
    "shutdown_pc":     ("🔌 Shut down",        shutdown_pc_command,     True),
    "cancel_shutdown": ("❌ Cancel shutdown",  cancel_shutdown_command, False),
    "restart_bot":     ("♻️ Restart this bot", restart_bot_command,     True),
    "start_kite":      ("▶️ Start Kite",       start_kite_command,      False),
    "stop_kite":       ("⏹ Stop Kite",         stop_kite_command,       True),
    "restart_kite":    ("🔄 Restart Kite",     restart_kite_command,    True),
    "kite_status":     ("ℹ️ Kite status",      kite_status_command,     False),
}

SECTIONS = {
    "services": ("⚙️ Services", [["start_service"], ["stop_service", "restart_service"]]),
    "monitor":  ("📊 Monitor",  [["system_status", "system_temps"], ["disk_usage", "list_processes"], ["get_logs", "screenshot"]]),
    "power":    ("⚡ Power",    [["lock_pc", "sleep_pc"], ["restart_pc", "shutdown_pc"], ["cancel_shutdown"], ["restart_bot"]]),
    "kite":     ("📈 Kite",     [["start_kite", "stop_kite"], ["restart_kite", "kite_status"]]),
}


def main_menu_markup() -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(SECTIONS["services"][0], callback_data="m:services"),
         InlineKeyboardButton(SECTIONS["monitor"][0], callback_data="m:monitor")],
        [InlineKeyboardButton(SECTIONS["power"][0], callback_data="m:power"),
         InlineKeyboardButton(SECTIONS["kite"][0], callback_data="m:kite")],
        [InlineKeyboardButton("📊 Quick status", callback_data="do:system_status")],
    ]
    return InlineKeyboardMarkup(rows)


def section_markup(section: str) -> InlineKeyboardMarkup:
    rows = []
    for row in SECTIONS[section][1]:
        rows.append([
            InlineKeyboardButton(ACTIONS[key][0], callback_data=("ask:" if ACTIONS[key][2] else "do:") + key)
            for key in row
        ])
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="m:main")])
    return InlineKeyboardMarkup(rows)


async def menu_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Shows the control panel (also used for /start and the 📋 Menu button)."""
    if update.effective_chat.id != ADMIN_CHAT_ID:
        logging.warning(f"Unauthorized menu access from {update.effective_chat.id}")
        return
    # A persistent one-tap "📋 Menu" button at the bottom of the chat
    await update.effective_message.reply_text(
        "🖥 PC Control Panel",
        reply_markup=ReplyKeyboardMarkup([[MENU_BUTTON_TEXT]], resize_keyboard=True, is_persistent=True),
    )
    await update.effective_message.reply_text("Choose a section:", reply_markup=main_menu_markup())


async def menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if update.effective_chat.id != ADMIN_CHAT_ID:
        await query.answer("Not authorized", show_alert=True)
        return
    data = query.data or ""
    kind, _, key = data.partition(":")

    if kind == "m":
        await query.answer()
        if key == "main" or key not in SECTIONS:
            await query.edit_message_text("Choose a section:", reply_markup=main_menu_markup())
        else:
            await query.edit_message_text(SECTIONS[key][0], reply_markup=section_markup(key))
        return

    if key not in ACTIONS:
        await query.answer("Unknown action", show_alert=True)
        return
    label, handler, _ = ACTIONS[key]

    if kind == "ask":
        await query.answer()
        confirm = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Yes, do it", callback_data="do:" + key),
            InlineKeyboardButton("✖️ No", callback_data="m:main"),
        ]])
        await query.edit_message_text(f"Are you sure? {label}", reply_markup=confirm)
        return

    if kind == "do":
        await query.answer(f"Running: {label}")
        logging.info(f"Menu action: {key}")
        await handler(update, context)

# --- Main Application ---
def other_manager_running() -> int | None:
    """Return the PID of another running manager_bot, if any."""
    me = os.getpid()
    skip = {me}
    try:
        skip.update(p.pid for p in psutil.Process(me).parents())
    except Exception:
        pass
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if proc.info["pid"] in skip:
                continue
            if not (proc.info["name"] or "").lower().startswith("python"):
                continue
            if "manager_bot" in " ".join(proc.info["cmdline"] or []).lower():
                return proc.info["pid"]
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return None


def main():
    """Start the bot."""
    logging.info("Manager Bot is starting...")
    other = other_manager_running()
    if other:
        logging.warning(f"Another Manager Bot is already running (pid={other}). Exiting to avoid Telegram Conflict.")
        sys.exit(3)

    application = ApplicationBuilder().token(BOT_TOKEN).post_init(on_startup).build()

    # Register command handlers
    application.add_handler(CommandHandler("start_service", start_service_command))
    application.add_handler(CommandHandler("stop_service", stop_service_command))
    application.add_handler(CommandHandler("restart_service", restart_service_command))
    application.add_handler(CommandHandler("start_kite", start_kite_command))
    application.add_handler(CommandHandler("stop_kite", stop_kite_command))
    application.add_handler(CommandHandler("restart_kite", restart_kite_command))
    application.add_handler(CommandHandler("kite_status", kite_status_command))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CommandHandler(["start", "menu"], menu_command))
    application.add_handler(MessageHandler(filters.Text([MENU_BUTTON_TEXT]), menu_command))
    application.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^(m|do|ask):"))
    application.add_handler(CommandHandler("lock_pc", lock_pc_command))
    application.add_handler(CommandHandler("cancel_shutdown", cancel_shutdown_command))
    application.add_handler(CommandHandler("screenshot", screenshot_command))
    application.add_handler(CommandHandler("restart_bot", restart_bot_command))

    # PC control commands
    application.add_handler(CommandHandler("restart_pc", restart_pc_command))
    application.add_handler(CommandHandler("sleep_pc", sleep_pc_command))
    application.add_handler(CommandHandler("shutdown_pc", shutdown_pc_command))

    # System monitoring commands
    application.add_handler(CommandHandler("system_status", system_status_command))
    application.add_handler(CommandHandler("system_temps", system_temps_command))
    application.add_handler(CommandHandler("list_processes", list_processes_command))
    application.add_handler(CommandHandler("get_logs", get_logs_command))

    # Advanced system control
    application.add_handler(CommandHandler("disk_usage", disk_usage_command))
    application.add_handler(CommandHandler("kill", kill_process_command))
    application.add_handler(CommandHandler("get_file", get_file_command))
    application.add_handler(CommandHandler("exec", exec_command))

    logging.info("Manager Bot is live and listening for service commands.")
    application.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
