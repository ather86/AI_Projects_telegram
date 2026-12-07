import psutil
import os

def find_and_kill_bot_process():
    """
    Finds and terminates any running Python processes that are executing 'telegram_gate.py' or 'manager_bot.py'.
    """
    killed_processes = []
    for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
        try:
            if proc.info['cmdline']:
                cmdline_str = " ".join(proc.info['cmdline'])
                if 'python' in proc.info['name'].lower() and ('telegram_gate.py' in cmdline_str or 'manager_bot.py' in cmdline_str):
                    pid = proc.info['pid']
                    print(f"Found conflicting bot process: PID={pid}, Command='{cmdline_str}'. Terminating it.")
                    p = psutil.Process(pid)
                    p.terminate()
                    p.wait()  # Wait for the process to terminate
                    print(f"Process {pid} terminated.")
                    killed_processes.append(pid)
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess) as e:
            print(f"Could not terminate process {proc.info.get('pid', '?')}: {e}")

    if not killed_processes:
        print("No running 'telegram_gate.py' or 'manager_bot.py' process found.")
    else:
        print(f"Terminated {len(killed_processes)} conflicting process(es).")

if __name__ == "__main__":
    find_and_kill_bot_process()
