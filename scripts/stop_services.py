"""Stop the gate bot and ComfyUI, never the manager bot."""
import psutil

killed = 0
for proc in psutil.process_iter(["pid", "name", "cmdline"]):
    try:
        if not (proc.info["name"] or "").lower().startswith("python"):
            continue
        cmd = " ".join(proc.info["cmdline"] or []).lower()
        if "manager_bot" in cmd or "stop_services" in cmd:
            continue
        if "telegram_gate" in cmd or "comfyui" in cmd or "studio_bot" in cmd:
            proc.kill()
            killed += 1
            print(f"Killed pid={proc.info['pid']}: {cmd[:120]}")
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        continue
print(f"Stopped {killed} process(es).")
