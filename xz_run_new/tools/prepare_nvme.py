#!/usr/bin/env python3
"""Namespace: if already correct, do nothing; otherwise detach/delete and create+attach.
Required LBA is 2^lbads bytes (lbads=9 -> 512).
"""

from __future__ import annotations

import json
import math
import os
import re
import stat
import subprocess
import sys
import time
import traceback


def die(msg: str) -> None:
    print(f"error: prepare_nvme: {msg}", file=sys.stderr)
    sys.exit(1)


def log(msg: str) -> None:
    print(f"prepare_nvme: {msg}")


def fmt_cmd(cmd: list[str]) -> str:
    return " ".join(cmd)


def fmt_proc(proc: subprocess.CompletedProcess[str]) -> str:
    err = (proc.stderr or "").strip()
    out = (proc.stdout or "").strip()
    parts = [f"exit={proc.returncode}"]
    if err:
        parts.append(f"stderr={err}")
    if out:
        parts.append(f"stdout={out}")
    if len(parts) == 1:
        parts.append("stderr/stdout empty")
    return "; ".join(parts)


def looks_like_missing_ssd(text: str) -> bool:
    t = text.lower()
    return any(
        s in t
        for s in (
            "no such file",
            "no such device",
            "no such device or address",
            "not a nvme device",
            "not an nvme device",
            "enxio",
            "enodev",
        )
    )


def die_nvme_failed(
    cmd: list[str], proc: subprocess.CompletedProcess[str], what: str
) -> None:
    blob = f"{proc.stderr}\n{proc.stdout}"
    if looks_like_missing_ssd(blob):
        die(
            f"SSD/controller not found or not visible while {what} ({fmt_cmd(cmd)}). "
            f"Check hardware.sh nvme_pcie_traddr; after setup.sh reset the kernel must see "
            f"/dev/nvmeN (not vfio). {fmt_proc(proc)}"
        )
    die(f"nvme failed while {what} ({fmt_cmd(cmd)}). {fmt_proc(proc)}")


def run_nvme(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    cmd = ["nvme", *args]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    except FileNotFoundError:
        die("nvme CLI not found in PATH; install nvme-cli")
    except OSError as e:
        die(f"cannot run {fmt_cmd(cmd)}: {type(e).__name__}: {e}")
    if check and proc.returncode != 0:
        die_nvme_failed(cmd, proc, "running nvme")
    return proc


def nvme_json(args: list[str]) -> object | None:
    cmd = ["nvme", *args, "-o", "json"]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    except FileNotFoundError:
        die("nvme CLI not found in PATH; install nvme-cli")
    except OSError as e:
        die(f"cannot run {fmt_cmd(cmd)}: {type(e).__name__}: {e}")
    if proc.returncode != 0:
        return None
    text = (proc.stdout or "").strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def controller_for_bdf(bdf: str) -> str:
    nvme_dir = f"{pci_sysfs_dir(bdf)}/nvme"
    deadline = time.time() + 20
    while True:
        names = os.listdir(nvme_dir) if os.path.isdir(nvme_dir) else []
        ready = len(names) == 1 and os.path.exists(f"/dev/{names[0]}")
        if ready or time.time() >= deadline:
            break
        time.sleep(0.2)
    if len(names) != 1:
        die(
            f"PCI {bdf} has kernel NVMe controllers {names} after setup.sh reset "
            "(expected exactly one). Check hardware.sh nvme_pcie_traddr."
        )
    ctrl = f"/dev/{names[0]}"
    try:
        mode = os.stat(ctrl).st_mode
    except OSError as e:
        die(f"cannot stat {ctrl} for PCI {bdf}: {type(e).__name__}: {e}")
    if not stat.S_ISCHR(mode):
        die(f"{ctrl} for PCI {bdf} is not a character device (mode={mode:#o})")
    return ctrl


def require_controller(ctrl: str) -> None:
    sysfs = f"/sys/class/nvme/{os.path.basename(ctrl)}"
    state_path = f"{sysfs}/state"
    state = ""
    deadline = time.time() + 30
    while os.path.exists(state_path):
        with open(state_path) as f:
            state = f.read().strip()
        if state == "live" or time.time() >= deadline:
            break
        time.sleep(0.2)
    if state and state != "live":
        die(f"{ctrl} did not become live within 30s (state={state})")
    proc = run_nvme(["id-ctrl", ctrl], check=False)
    if proc.returncode != 0:
        die_nvme_failed(["nvme", "id-ctrl", ctrl], proc, f"identifying {ctrl}")


def refuse_if_in_use(ctrl: str) -> None:
    name = os.path.basename(ctrl)
    ctrl_dir = os.path.realpath(f"/sys/class/nvme/{name}")
    multipath = set()
    for entry in os.listdir(ctrl_dir):
        m = re.fullmatch(r"nvme(\d+)c\d+n(\d+)", entry)
        if m:
            multipath.add(f"nvme{m.group(1)}n{m.group(2)}")
    blocks: list[str] = []
    for blk in os.listdir("/sys/block"):
        path = os.path.realpath(f"/sys/block/{blk}")
        if not path.startswith(ctrl_dir + os.sep) and blk not in multipath:
            continue
        blocks.append(blk)
        blocks.extend(
            p for p in os.listdir(f"/sys/block/{blk}") if p.startswith(blk + "p")
        )
    used: set[str] = set()
    for table in ("/proc/mounts", "/proc/swaps"):
        with open(table, encoding="utf-8") as f:
            for line in f:
                src = line.split()[0]
                if src.startswith("/dev/"):
                    used.add(os.path.basename(os.path.realpath(src)))
    busy = []
    for blk in blocks:
        holder_dir = next(
            (d for d in (f"/sys/block/{blk}/holders",
                         f"/sys/class/block/{blk}/holders") if os.path.isdir(d)),
            None,
        )
        holders = os.listdir(holder_dir) if holder_dir else []
        if blk in used or holders:
            busy.append(f"{blk}(mounted/swap={blk in used} holders={holders})")
    if busy:
        die(
            f"refusing to modify {ctrl}: the OS is using it ({', '.join(busy)}). "
            "hardware.sh nvme_pcie_traddr points at a system disk on this node"
        )


def parse_int(value: object) -> int:
    if isinstance(value, bool):
        die(f"unexpected bool: {value}")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value, 0)
        except ValueError:
            die(f"not an integer: {value!r}")
    die(f"not an integer: {value!r}")
    return 0


def lbads_from_bytes(n: int) -> int:
    if n <= 0 or (n & (n - 1)) != 0:
        die(f"LBA data size {n} is not a power of two")
    return int(math.log2(n))


def list_nsids(ctrl: str) -> list[int]:
    data = nvme_json(["list-ns", ctrl])
    if isinstance(data, list):
        return [parse_int(x) for x in data]
    if isinstance(data, dict):
        if "nsids" in data:
            return [parse_int(x) for x in data["nsids"]]
        if "nsid_list" in data:
            out: list[int] = []
            for item in data["nsid_list"]:
                if isinstance(item, dict):
                    if "nsid" not in item:
                        die(f"unrecognized nvme list-ns nsid_list entry: {item!r}")
                    out.append(parse_int(item["nsid"]))
                else:
                    out.append(parse_int(item))
            return out
    proc = run_nvme(["list-ns", ctrl], check=False)
    if proc.returncode != 0:
        die_nvme_failed(["nvme", "list-ns", ctrl], proc, f"listing namespaces on {ctrl}")
    nsids: list[int] = []
    for line in proc.stdout.splitlines():
        m = re.search(r":\s*(0x[0-9a-fA-F]+|\d+)\s*$", line)
        if m:
            nsids.append(int(m.group(1), 0))
    if not nsids and proc.stdout.strip():
        die(
            f"unrecognized nvme list-ns output on {ctrl}: {proc.stdout.strip()!r}"
        )
    return nsids


def formats_from_lbafs(lbafs: object, flbas: int) -> tuple[list[int], int | None]:
    if not isinstance(lbafs, list) or not lbafs:
        return [], None
    ds_list: list[int] = []
    for item in lbafs:
        if not isinstance(item, dict):
            die(f"unexpected lbaf entry: {item!r}")
        if "ds" in item:
            ds_list.append(parse_int(item["ds"]))
        elif "lbads" in item:
            ds_list.append(parse_int(item["lbads"]))
        elif "in_use" in item and "data_size" in item:
            ds_list.append(lbads_from_bytes(parse_int(item["data_size"])))
        elif "data_size" in item:
            ds_list.append(lbads_from_bytes(parse_int(item["data_size"])))
        else:
            die(f"lbaf missing ds: {item!r}")
    in_use = None
    idx = flbas & 0xF
    if 0 <= idx < len(ds_list):
        in_use = ds_list[idx]
    return ds_list, in_use


def parse_id_ns_text(text: str) -> dict[str, object]:
    out: dict[str, object] = {}
    m = re.search(r"(?im)^\s*(nsze|nsize)\s*:\s*(0x[0-9a-fA-F]+|\d+)", text)
    if m:
        out["nsze"] = int(m.group(2), 0)
    m = re.search(r"(?im)^\s*(ncap|ncaps?)\s*:\s*(0x[0-9a-fA-F]+|\d+)", text)
    if m:
        out["ncap"] = int(m.group(2), 0)
    m = re.search(
        r"(?im)^\s*(flbas|formatted lba size)\s*:\s*(0x[0-9a-fA-F]+|\d+)", text
    )
    flbas = int(m.group(2), 0) if m else 0
    out["flbas"] = flbas

    ds_by_idx: dict[int, int] = {}
    in_use: int | None = None
    for m in re.finditer(
        r"(?im)lbaf\s+(\d+)\s*:.*?lbads\s*:\s*(\d+)([^\n]*)", text
    ):
        idx = int(m.group(1))
        ds = int(m.group(2))
        ds_by_idx[idx] = ds
        if "in use" in m.group(3).lower():
            in_use = ds
    for m in re.finditer(
        r"(?im)lba format\s+(\d+)\s*:.*?\bdata size\s*:\s*(\d+)", text
    ):
        idx = int(m.group(1))
        ds_by_idx[idx] = lbads_from_bytes(int(m.group(2)))
    if ds_by_idx:
        max_idx = max(ds_by_idx)
        ds_list = [ds_by_idx.get(i, -1) for i in range(max_idx + 1)]
        out["ds_list"] = ds_list
        if in_use is None and 0 <= (flbas & 0xF) < len(ds_list):
            in_use = ds_list[flbas & 0xF]
        out["in_use_lbads"] = in_use
    return out


def id_ns(ctrl: str, nsid: int | None, required: bool = False) -> dict[str, object]:
    args = ["id-ns", ctrl]
    if nsid is not None:
        args += ["-n", hex(nsid) if nsid == 0xFFFFFFFF else str(nsid)]
    data = nvme_json(args)
    if isinstance(data, dict):
        nsze = data.get("nsze", data.get("nsize"))
        ncap = data.get("ncap")
        flbas = parse_int(data.get("flbas", 0))
        ds_list, in_use = formats_from_lbafs(data.get("lbafs"), flbas)
        out: dict[str, object] = {"flbas": flbas, "ds_list": ds_list, "in_use_lbads": in_use}
        if nsze is not None:
            out["nsze"] = parse_int(nsze)
        if ncap is not None:
            out["ncap"] = parse_int(ncap)
        if ds_list or nsze is not None:
            return out
    proc = run_nvme(args, check=False)
    if proc.returncode != 0:
        if required:
            die_nvme_failed(["nvme", *args], proc, f"identifying namespace on {ctrl}")
        return {}
    parsed = parse_id_ns_text(proc.stdout)
    if required and "nsze" not in parsed:
        die(
            f"unrecognized nvme id-ns output on {ctrl} nsid={nsid}: "
            f"{(proc.stdout or '').strip()!r}"
        )
    return parsed


def list_attached_controllers(ctrl: str, nsid: int) -> set[int]:
    data = nvme_json(["list-ctrl", ctrl, "-n", str(nsid)])
    found: set[int] = set()
    if isinstance(data, dict):
        for key in ("ctrl_list", "ctrlid_list", "ctrls"):
            if key in data and isinstance(data[key], list):
                for item in data[key]:
                    if isinstance(item, dict):
                        if not item:
                            die(f"unrecognized nvme list-ctrl entry: {item!r}")
                        found.add(parse_int(next(iter(item.values()))))
                    else:
                        found.add(parse_int(item))
    if found:
        return found
    proc = run_nvme(["list-ctrl", ctrl, "-n", str(nsid)], check=False)
    if proc.returncode != 0:
        proc2 = run_nvme(["list-ctrl", f"{ctrl}n{nsid}"], check=False)
        if proc2.returncode != 0:
            die(
                "nvme list-ctrl failed; cannot tell which controllers own "
                f"{ctrl} nsid={nsid}. first: {fmt_proc(proc)}; "
                f"retry on {ctrl}n{nsid}: {fmt_proc(proc2)}"
            )
        proc = proc2
    for m in re.finditer(r"0x[0-9a-fA-F]+", proc.stdout):
        found.add(int(m.group(0), 0))
    for m in re.finditer(r"(?i)controller(?:\s+identifier)?\s*:?\s*(\d+)", proc.stdout):
        found.add(int(m.group(1)))
    if not found and proc.stdout.strip():
        die(
            f"unrecognized nvme list-ctrl output on {ctrl} nsid={nsid}: "
            f"{proc.stdout.strip()!r}"
        )
    return found


def pick_flbas(ds_list: list[int], want_lbads: int) -> int:
    for i, ds in enumerate(ds_list):
        if ds == want_lbads:
            return i
    die(
        f"controller has no LBA format with lbads={want_lbads} "
        f"(512 bytes if 9); supported={ds_list}"
    )
    return 0


def wait_ns(ctrl: str, nsid: int) -> None:
    name = os.path.basename(ctrl)
    sysfs = f"/sys/class/nvme/{name}/{name}n{nsid}"
    node = f"{ctrl}n{nsid}"
    run_nvme(["ns-rescan", ctrl], check=False)
    deadline = time.time() + 10
    while time.time() < deadline:
        if os.path.exists(sysfs) or os.path.exists(node):
            return
        time.sleep(0.2)
    die(f"namespace {nsid} did not appear under {ctrl} after create/attach")


def current_state(ctrl: str, nsid: int) -> dict[str, object]:
    info = id_ns(ctrl, nsid, required=True)
    if "nsze" not in info:
        die(f"nvme id-ns {ctrl} -n {nsid} did not report nsze")
    attached = list_attached_controllers(ctrl, nsid)
    info["attached"] = attached
    return info


def recreate(ctrl: str, nsze: int, ncap: int, ctrlid: int, flbas: int) -> int:
    nsids = list_nsids(ctrl)
    for nsid in nsids:
        log(f"detach-ns nsid={nsid}")
        run_nvme(
            ["detach-ns", ctrl, "-n", str(nsid), "-c", "0xffffffff"],
            check=False,
        )
        log(f"delete-ns nsid={nsid}")
        run_nvme(["delete-ns", ctrl, "-n", str(nsid)])
    log(
        f"create-ns nsze={nsze} ncap={ncap} flbas={flbas} "
        f"attach={hex(ctrlid)}"
    )
    proc = run_nvme(
        [
            "create-ns",
            ctrl,
            f"--nsze={nsze}",
            f"--ncap={ncap}",
            f"--flbas={flbas}",
            "-dps=0",
        ]
    )
    m = re.search(r"(?i)nsid[:\s]+(\d+)", proc.stdout)
    nsid = int(m.group(1)) if m else 1
    run_nvme(
        [
            "attach-ns",
            ctrl,
            f"--namespace-id={nsid}",
            f"-controllers={hex(ctrlid)}",
        ]
    )
    wait_ns(ctrl, nsid)
    return nsid


def verify(
    ctrl: str, nsze: int, ncap: int, ctrlid: int, want_lbads: int
) -> tuple[bool, str]:
    nsids = list_nsids(ctrl)
    if len(nsids) != 1:
        return False, f"namespace count {len(nsids)} != 1 ({nsids})"
    nsid = nsids[0]
    if nsid != 1:
        return False, f"nsid {nsid} != 1"
    st = current_state(ctrl, nsid)
    if parse_int(st["nsze"]) != nsze:
        return False, f"nsze {st['nsze']} != {nsze}"
    if parse_int(st["ncap"]) != ncap:
        return False, f"ncap {st['ncap']} != {ncap}"
    in_use = st.get("in_use_lbads")
    if in_use != want_lbads:
        return False, f"in-use lbads {in_use} != {want_lbads}"
    attached = st.get("attached")
    if not isinstance(attached, set) or ctrlid not in attached:
        return False, f"controller {hex(ctrlid)} not attached ({attached})"
    return True, f"nsid=1 nsze={nsze} ncap={ncap} lbads={want_lbads} ctrl={hex(ctrlid)}"


def formats_for_create(ctrl: str, nsids: list[int]) -> list[int]:
    if nsids:
        info = id_ns(ctrl, nsids[0])
        ds_list = info.get("ds_list")
        if isinstance(ds_list, list) and ds_list:
            return [int(x) for x in ds_list]
    for nsid in (0xFFFFFFFF, 0):
        info = id_ns(ctrl, nsid)
        ds_list = info.get("ds_list")
        if isinstance(ds_list, list) and ds_list:
            return [int(x) for x in ds_list]
    die(
        f"cannot read LBA formats from {ctrl} "
        f"(id-ns of existing NS and of nsid 0xFFFFFFFF/0 all failed)"
    )
    return []


def parse_argv_int(name: str, raw: str) -> int:
    try:
        return int(raw, 0)
    except ValueError:
        die(f"{name} is not an integer: {raw!r}")
    return 0


def normalize_pci_bdf(raw: str) -> str:
    s = re.sub(r"\s+", "", raw).lower()
    if re.fullmatch(r"[0-9a-f]{2}:[0-9a-f]{2}\.[0-9a-f]+", s):
        s = "0000:" + s
    if not re.fullmatch(r"[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-9a-f]+", s):
        die(f"not a PCI BDF: {raw!r}")
    return s


def pci_sysfs_dir(bdf: str) -> str:
    for name in (bdf, bdf[5:] if bdf.startswith("0000:") else f"0000:{bdf}"):
        path = f"/sys/bus/pci/devices/{name}"
        if os.path.isdir(path):
            return path
    die(f"PCI device {bdf} not found under /sys/bus/pci/devices")
    return ""


def unbind_from_kernel_nvme(want: str) -> None:
    dev = pci_sysfs_dir(want)
    driver_link = os.path.join(dev, "driver")
    if not os.path.exists(driver_link):
        log(f"{want} has no driver; skip unbind")
        return
    try:
        bound = os.path.basename(os.path.realpath(driver_link))
    except OSError as e:
        die(f"cannot read driver for {want}: {type(e).__name__}: {e}")
    if bound != "nvme":
        log(f"{want} is bound to {bound}, not nvme; skip kernel unbind")
        return
    unbind_path = "/sys/bus/pci/drivers/nvme/unbind"
    slot = os.path.basename(dev)
    log(f"unbind {slot} from nvme")
    try:
        with open(unbind_path, "w", encoding="utf-8") as f:
            f.write(slot)
    except OSError as e:
        die(f"cannot unbind {slot} from nvme ({unbind_path}): {type(e).__name__}: {e}")


def ensure_namespace(
    ctrl: str, nsze: int, ncap: int, ctrlid: int, want_lbads: int
) -> None:
    ok, detail = verify(ctrl, nsze, ncap, ctrlid, want_lbads)
    if ok:
        log(f"already correct: {detail}")
        return

    log(f"incorrect: {detail}")
    nsids = list_nsids(ctrl)
    ds_list = formats_for_create(ctrl, nsids)
    flbas = pick_flbas(ds_list, want_lbads)

    only_missing_attach = False
    if len(nsids) == 1 and nsids[0] == 1:
        st = current_state(ctrl, 1)
        if (
            parse_int(st["nsze"]) == nsze
            and parse_int(st["ncap"]) == ncap
            and st.get("in_use_lbads") == want_lbads
        ):
            only_missing_attach = True

    if only_missing_attach:
        log(f"attach-ns nsid=1 controllers={hex(ctrlid)}")
        run_nvme(
            [
                "attach-ns",
                ctrl,
                "--namespace-id=1",
                f"-controllers={hex(ctrlid)}",
            ]
        )
        wait_ns(ctrl, 1)
    else:
        recreate(ctrl, nsze, ncap, ctrlid, flbas)

    ok, detail = verify(ctrl, nsze, ncap, ctrlid, want_lbads)
    if not ok:
        die(f"still incorrect after modify: {detail}")
    log(f"updated: {detail}")


def main() -> None:
    if len(sys.argv) != 6:
        die(
            "usage: prepare_nvme.py PCIE NSZE NCAP CONTROLLERS LBADS "
            f"(got {len(sys.argv) - 1} args: {sys.argv[1:]})"
        )
    bdf = normalize_pci_bdf(sys.argv[1])
    nsze = parse_argv_int("nsze", sys.argv[2])
    ncap = parse_argv_int("ncap", sys.argv[3])
    ctrlid = parse_argv_int("controllers", sys.argv[4])
    want_lbads = parse_argv_int("lbads", sys.argv[5])
    if nsze <= 0 or ncap <= 0:
        die(f"nsze and ncap must be > 0 (nsze={nsze} ncap={ncap})")
    if want_lbads <= 0:
        die(f"lbads must be > 0 (got {want_lbads})")
    ctrl = controller_for_bdf(bdf)
    log(f"data disk {bdf} is {ctrl}")
    require_controller(ctrl)
    refuse_if_in_use(ctrl)
    ensure_namespace(ctrl, nsze, ncap, ctrlid, want_lbads)
    proc = run_nvme(["list"], check=False)
    sys.stdout.write(proc.stdout)
    if proc.returncode != 0:
        die_nvme_failed(["nvme", "list"], proc, "listing NVMe devices")
    unbind_from_kernel_nvme(bdf)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as e:
        traceback.print_exc()
        die(f"unexpected error ({type(e).__name__}): {e}")
