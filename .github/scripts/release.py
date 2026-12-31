"""Build and publish Ekken plugins from the repository root."""
import argparse
import hashlib
from contextlib import closing
from http.client import HTTPSConnection
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from zipfile import ZipFile
from urllib.parse import unquote, urlsplit

CATALOG = Path("hub/catalog.json")
TAG = "plugins"


def run(*args):
    subprocess.run(args, check=True)


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def dispatch():
    origin = output("git", "remote", "get-url", "origin")
    remote = urlsplit(origin.replace("git@github.com:", "ssh://git@github.com/", 1)
                      if origin.startswith("git@github.com:") else origin)
    repo = remote.path.lstrip("/").removesuffix(".git")
    if (remote.scheme not in ("https", "ssh") or remote.hostname != "github.com"
            or not re.fullmatch(r"[\w.-]+/[\w.-]+", repo)):
        raise SystemExit("Expected a github.com origin remote.")
    spec = json.loads(Path("plugin.json").read_text())["spec"]
    plugin = spec.get("id") or spec.get("node", {}).get("type") or spec.get("provider", {}).get("id")
    if not plugin:
        raise SystemExit("Missing plugin ID in plugin.json.")

    token = os.getenv("GH_TOKEN") or os.getenv("GITHUB_TOKEN")
    if not token and remote.scheme == "https":
        token = unquote(remote.password or remote.username or "")
        if not re.fullmatch(r"[A-Za-z0-9_]+", token):
            token = None
    page = f"https://github.com/{repo}/actions/workflows/plugins.yml"
    if not token:
        raise SystemExit(f"No GitHub credentials. Set GH_TOKEN with Actions write access or run {plugin} at {page}")

    body = json.dumps({"ref": "main", "inputs": {"plugin": plugin}})
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
               "Content-Type": "application/json", "User-Agent": "ekken-plugins"}
    try:
        with closing(HTTPSConnection("api.github.com", timeout=30)) as conn:
            conn.request("POST", f"/repos/{repo}/actions/workflows/plugins.yml/dispatches", body, headers)
            response = conn.getresponse()
            payload = response.read()
    except OSError as exc:
        raise SystemExit(f"GitHub request failed: {exc}") from None
    if response.status not in (200, 204):
        raise SystemExit(f"GitHub returned HTTP {response.status}. Check workflow access and Actions write permission. {page}")
    print(f"Release requested for {plugin}: {json.loads(payload).get('html_url', page) if payload else page}")


def plugin_folder(selected):
    matches = [p.parent for p in Path(".").glob("*/plugin.json")
               if output("make", "-s", "-C", p.parent, "id") == selected]
    if len(matches) != 1:
        raise SystemExit(f"Unknown or duplicate plugin ID: {selected}")
    return matches[0]


def cache_key(selected, folder):
    digest = hashlib.sha256()
    for name in ("go.mod", "go.sum"):
        path = folder / name
        if path.is_file():
            digest.update(path.read_bytes())
    platform = output("go", "env", "GOVERSION", "GOOS", "GOARCH").replace("\n", "-")
    return f"{platform}-{selected}-{digest.hexdigest()}"


def plugin_info(manifest):
    spec = manifest["spec"]
    return spec.get("node", spec.get("provider", spec))


def prepare_version(selected, folder):
    path = folder / "plugin.json"
    manifest = json.loads(path.read_text())
    info = plugin_info(manifest)
    version = info.get("version") or manifest.get("hub", {}).get("initial_version", "1.0.0")
    plugins = json.loads(CATALOG.read_text())["plugins"]
    previous = next((p["version"] for p in plugins if p["id"] == selected), None)
    for value in (version, previous):
        if value is not None and not re.fullmatch(r"[0-9]+[.][0-9]+[.][0-9]+", value):
            raise SystemExit(f"Invalid version for {selected}: {value}")
    if previous and tuple(map(int, version.split("."))) <= tuple(map(int, previous.split("."))):
        base, patch = previous.rsplit(".", 1)
        version = f"{base}.{int(patch) + 1}"
    if info.get("version") != version:
        info["version"] = version
        path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")


def build(selected, folder, dist):
    forbidden = re.compile(r"(^|/)(\.telegram\.mk|app|app\.exe|\.env)$|\.(pem|key|zip|zip\.sha256)$")
    for path in output("git", "ls-files", "-z").split("\0"):
        if forbidden.search(path):
            raise SystemExit(f"Remove tracked credentials or binaries before publishing: {path}")

    prepare_version(selected, folder)
    run("make", "-C", folder, "test")
    # Only the dedicated Telegram step receives application credentials.
    if selected != "telegram":
        run("make", "-C", folder, "release", f"DIST={dist}")


def catalog_entry(selected, folder, dist):
    manifest = json.loads((folder / "plugin.json").read_text())
    spec, hub = manifest["spec"], manifest.get("hub", {})
    info = plugin_info(manifest)
    nodes = spec.get("nodes", [info])
    meta = {"icon": info.get("icon", "")}
    if "protocol_version" in spec:
        meta["protocol_version"] = spec["protocol_version"]
    if manifest["kind"] == "node":
        tags = dict.fromkeys(tag for node in nodes for tag in node.get("tags", []))
        meta["tags"] = hub.get("tags", list(tags))
        meta["actions"] = hub.get("actions", [
            {"type": a["type"], "description": a.get("description", "")}
            for node in nodes for a in node["actions"]
        ])

    repo = os.environ["GITHUB_REPOSITORY"]
    root = f"https://github.com/{repo}"
    version = info["version"]

    targets = output("make", "-s", "-C", folder, "targets").split()
    if not targets or sorted(spec.get("platforms", targets)) != sorted(targets):
        raise SystemExit(f"Invalid release targets for {selected}")
    packages = {p.name: p for p in dist.glob("*.zip")}
    assets = []
    for target in targets:
        system, arch = target.split("/")
        name = f"{selected}-{system}-{arch}.zip"
        if name not in packages:
            raise SystemExit(f"Missing or duplicate target: {name}")
        with ZipFile(packages[name]) as archive:
            if plugin_info(json.loads(archive.read("plugin.json")))["version"] != version:
                raise SystemExit(f"Version mismatch in {name}")
        assets.append({
            "os": system, "arch": arch,
            "download_url": f"{root}/releases/download/{TAG}/{name}",
            "checksum": "sha256:" + hashlib.sha256(packages.pop(name).read_bytes()).hexdigest(),
        })
    if packages:
        raise SystemExit(f"Unexpected packages: {list(packages)}")
    return {
        "id": selected, "name": hub.get("name") or info.get("label") or info.get("name") or selected,
        "kind": manifest["kind"], "version": version,
        "description": hub.get("description", info.get("description", "")),
        "kind_meta": meta,
        "repo": {"url": f"{root}/tree/main/{folder}", "about": f"{root}/blob/main/{folder}/README.md",
                 "author": repo.split("/")[0]},
        "artifacts": assets,
    }


def publish(selected, folder, dist):
    data = json.loads(CATALOG.read_text())
    plugins = data["plugins"]
    matches = [i for i, plugin in enumerate(plugins) if plugin["id"] == selected]
    if len(matches) > 1:
        raise SystemExit(f"Duplicate catalog entry: {selected}")
    entry = catalog_entry(selected, folder, dist)
    packages = sorted(dist.glob("*.zip"))
    run("gh", "auth", "setup-git")
    head = output("git", "rev-parse", "HEAD")
    remote = output("git", "ls-remote", "origin", "refs/heads/main").partition("\t")[0]
    if remote != head:
        raise SystemExit("main changed. Retry the release.")
    if subprocess.run(["gh", "release", "view", TAG], stdout=subprocess.DEVNULL).returncode:
        run("gh", "release", "create", TAG, "--target", head, "--title", "Ekken plugins",
            "--notes", "Current Hub builds")
    run("gh", "release", "upload", TAG, *packages, "--clobber")
    with tempfile.TemporaryDirectory() as tmp:
        for path in packages:
            run("gh", "release", "download", TAG, "--pattern", path.name, "--dir", tmp)
            run("cmp", path, Path(tmp) / path.name)
    if matches:
        plugins[matches[0]] = entry
    else:
        plugins.append(entry)
    CATALOG.write_text(json.dumps(data, indent=4, ensure_ascii=False) + "\n")
    run("git", "config", "user.name", "github-actions[bot]")
    run("git", "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    run("git", "commit", "-m", f"Release {selected} {entry['version']}", "--", CATALOG, folder / "plugin.json")
    run("git", "push", "origin", "HEAD:main")


if __name__ == "__main__":
    commands = {"build": build, "publish": publish}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=[*commands, "dispatch", "cache-key"])
    command = parser.parse_args().command
    if command == "dispatch":
        dispatch()
        raise SystemExit(0)
    selected = os.environ["PLUGIN"]
    folder = plugin_folder(selected)
    if command == "cache-key":
        print(cache_key(selected, folder))
    else:
        commands[command](selected, folder, Path(os.environ["DIST"]).resolve())
