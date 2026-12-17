"""Rebuild the shard state matrix and quorum plot from the Go test traces."""

import re
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

ROOT = Path(__file__).resolve().parents[1]
INK, MUTED, SEA = "#142e48", "#42596c", "#006c67"
RULE, PALE, RUST = "#ced9e4", "#edf2f7", "#aa401d"


def frame(title, subtitle, height):
    fig, ax = plt.subplots(figsize=(12, height / 100))
    fig.subplots_adjust(0, 0, 1, 1)
    ax.set(xlim=(0, 1200), ylim=(height, 0))
    ax.axis("off")
    ax.text(36, 44, title, color=INK, fontsize=19, weight="bold")
    ax.text(36, 78, subtitle, color=MUTED, fontsize=12)
    ax.plot([36, 1164], [100, 100], color=RULE, lw=1)
    return fig, ax


def save(fig, name):
    fig.savefig(ROOT / "assets" / name, dpi=150, facecolor="white")
    plt.close(fig)


def migration():
    trace = (ROOT / "docs/handoff-replay.txt").read_text(encoding="utf-8")
    states = re.findall(r"restored (\w+) A=(\w+) B=(\w+)", trace)
    expected = ["before_freeze", "after_freeze", "after_install", "after_delete"]
    if [k for k, _, _ in states] != expected or "--- PASS: TestHandoffReplay " not in trace:
        raise ValueError("The trace must contain four successful snapshot boundaries")
    fig, ax = frame("Shard ownership after snapshot recovery",
                    "Observed states of a single shard during migration from group A to group B", 415)
    colors = {"Serving": (SEA, "white"), "Frozen": ("#fae4cd", "#863911"), "Absent": (PALE, MUTED)}
    for i, title in enumerate(["Source  A", "Destination  B", "Writable groups"]):
        ax.text(36, [199, 277, 356][i], title, color=INK, fontsize=13, va="center", weight="bold")
    for i, (point, a, b) in enumerate(states):
        x = 342 + i * 232
        ax.text(x, 134, point.replace("_", " ").capitalize(), color=INK, fontsize=13,
                ha="center", va="center", weight="bold")
        for state, y in [(a, 199), (b, 277)]:
            fill, fg = colors[state]
            ax.add_patch(Rectangle((x - 112, y - 35), 224, 70, facecolor=fill))
            ax.text(x, y, state, fontsize=14, color=fg, weight="bold", va="center", ha="center")
        owners = [name for name, state in zip("AB", [a, b]) if state == "Serving"]
        if len(owners) > 1:
            raise ValueError("Conflicting write ownership")
        ax.text(x, 356, "1   /   " + owners[0] if owners else "0   /   none", color=SEA if owners else RUST,
                ha="center", va="center", fontsize=13, weight="bold")
    save(fig, "migration.png")


def quorum():
    trace = (ROOT / "docs/quorum-regression.txt").read_text(encoding="utf-8")
    match = re.search(r"matchIndex=\[([\d ]+)\]: committed (\d+), want (1)\b", trace)
    if not match or "--- PASS: TestCommitQuorum" not in trace:
        raise ValueError("Missing counterexample or passing rerun")
    indices = list(map(int, match[1].split()))
    needed = len(indices) // 2 + 1
    fig, ax = frame("Replication threshold in a four-member group",
                    "Both entries belong to the current term. The leader has replicated entry 2 to one follower.", 356)
    for j, label in enumerate(["Log index", "Leader", "Peer 1", "Peer 2", "Peer 3", "Replicas", "Decision"]):
        ax.text([110, 267, 414, 561, 708, 885, 1072][j], 138, label, color=MUTED, fontsize=12,
                weight="bold", ha="center")
    for entry, y in [(1, 193), (2, 277)]:
        ax.text(110, y, str(entry), color=INK, fontsize=16, weight="bold", va="center", ha="center")
        count = sum(n >= entry for n in indices)
        for k, n in enumerate(indices):
            x = 267 + k * 147
            ax.add_patch(Rectangle((x - 69, y - 35), 138, 70, facecolor=SEA if n >= entry else PALE))
            ax.text(x, y, "Stored" if n >= entry else "Missing", color="white" if n >= entry else MUTED,
                    fontsize=12, va="center", ha="center")
        ax.text(885, y, f"{count} / {len(indices)}", color=INK, fontsize=14, weight="bold",
                va="center", ha="center")
        ax.text(1072, y, "Commit" if count >= needed else "Wait", weight="bold", va="center", ha="center",
                color=SEA if count >= needed else RUST, fontsize=14)
    save(fig, "quorum.png")


if __name__ == "__main__":
    migration()
    quorum()
