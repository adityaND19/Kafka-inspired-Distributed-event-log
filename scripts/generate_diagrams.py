#!/usr/bin/env python3
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "docs", "diagrams"))
os.makedirs(OUT_DIR, exist_ok=True)


def draw_box(ax, x, y, w, h, title, subtitle="", facecolor="#f8fafc", edgecolor="#334155", title_color="#0f172a", lw=1.6, title_size=10, sub_size=8):
    box = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.02,rounding_size=0.04",
        facecolor=facecolor, edgecolor=edgecolor, linewidth=lw, zorder=3
    )
    ax.add_patch(box)
    if subtitle:
        ax.text(x + w / 2, y + h * 0.65, title, ha="center", va="center", fontsize=title_size, fontweight="bold", color=title_color, zorder=4)
        ax.text(x + w / 2, y + h * 0.30, subtitle, ha="center", va="center", fontsize=sub_size, color="#475569", zorder=4)
    else:
        ax.text(x + w / 2, y + h / 2, title, ha="center", va="center", fontsize=title_size, fontweight="bold", color=title_color, zorder=4)


def draw_arrow(ax, x1, y1, x2, y2, label="", color="#1e293b", style="-", lw=1.6, rad=0.0, label_offset=(0, 0.03)):
    arr = FancyArrowPatch(
        (x1, y1), (x2, y2),
        connectionstyle=f"arc3,rad={rad}",
        arrowstyle="-|>,head_length=6,head_width=3.5",
        linestyle=style, color=color, linewidth=lw, zorder=5
    )
    ax.add_patch(arr)
    if label:
        mx = (x1 + x2) / 2 + label_offset[0]
        my = (y1 + y2) / 2 + label_offset[1]
        ax.text(mx, my, label, ha="center", va="center", fontsize=7.8, color=color, fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.85), zorder=6)


def make_architecture_diagram():
    fig, ax = plt.subplots(figsize=(12, 6.4))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 6.4)
    ax.axis("off")

    # Title banner
    ax.text(6.0, 6.1, "Kafka-Lite Distributed Event Log Architecture", ha="center", va="center", fontsize=14, fontweight="bold", color="#0f172a")

    # Ownership Service (Top)
    draw_box(ax, 3.8, 4.7, 4.4, 1.0, "Ownership & Consensus Coordinator",
             "gRPC :8000 | Leases (2000ms TTL) + Epoch Fencing\nGroup Coordination & Durable Offsets",
             facecolor="#fef3c7", edgecolor="#d97706", title_color="#92400e", lw=2.0, title_size=11, sub_size=8.5)

    # Producers (Left)
    draw_box(ax, 0.3, 2.2, 2.1, 1.3, "Producers",
             "FNV-1a(key) % N\nAuto-retry on failover\nEpoch-stamped writes",
             facecolor="#dbeafe", edgecolor="#2563eb", title_color="#1e40af", lw=1.8, title_size=11, sub_size=8.2)

    # Consumer Group (Right)
    draw_box(ax, 9.6, 2.2, 2.1, 1.3, "Consumer Group",
             "Assigned partitions\nReads <= High Watermark\nDurable committed offsets",
             facecolor="#dcfce7", edgecolor="#16a34a", title_color="#166534", lw=1.8, title_size=11, sub_size=8.2)

    # Brokers (Center)
    brokers = [
        ("Broker 1 (:9091)", 2.9, "P0 Leader (Ep 1)", "P2 Follower"),
        ("Broker 2 (:9092)", 5.1, "P1 Leader (Ep 1)", "P0 Follower"),
        ("Broker 3 (:9093)", 7.3, "P2 Leader (Ep 1)", "P1 Follower"),
    ]
    for title, bx, p_lead, p_fol in brokers:
        outer = FancyBboxPatch((bx, 0.6), 1.9, 3.2, boxstyle="round,pad=0.02,rounding_size=0.05",
                               facecolor="#f1f5f9", edgecolor="#475569", linewidth=1.6, zorder=2)
        ax.add_patch(outer)
        ax.text(bx + 0.95, 3.55, title, ha="center", va="center", fontsize=9.5, fontweight="bold", color="#0f172a", zorder=4)
        draw_box(ax, bx + 0.15, 2.35, 1.6, 0.85, p_lead, "Append + fsync", facecolor="#e0e7ff", edgecolor="#4f46e5", title_size=9, sub_size=7.5)
        draw_box(ax, bx + 0.15, 1.05, 1.6, 0.85, p_fol, "Sync + Ack HW", facecolor="#e2e8f0", edgecolor="#64748b", title_size=9, sub_size=7.5)

    # Ownership lease arrows
    draw_arrow(ax, 4.8, 4.7, 3.85, 3.85, "Heartbeat / Lease", color="#d97706", style="--", label_offset=(-0.45, 0.0))
    draw_arrow(ax, 6.0, 4.7, 6.05, 3.85, "Metadata", color="#d97706", style="--", label_offset=(0.35, 0.0))
    draw_arrow(ax, 7.2, 4.7, 8.25, 3.85, "Epoch Fence", color="#d97706", style="--", label_offset=(0.45, 0.0))

    # Produce / Fetch solid arrows
    draw_arrow(ax, 2.42, 2.85, 3.03, 2.80, "Produce", color="#2563eb", lw=2.0, label_offset=(0, 0.25))
    draw_arrow(ax, 9.05, 2.80, 9.58, 2.85, "Fetch", color="#16a34a", lw=2.0, label_offset=(0, 0.25))

    # Replication green dashed arrows
    draw_arrow(ax, 4.65, 2.55, 5.25, 1.55, "Replicate P0", color="#059669", style="--", lw=1.5, label_offset=(0.0, 0.25))
    draw_arrow(ax, 6.85, 2.55, 7.45, 1.55, "Replicate P1", color="#059669", style="--", lw=1.5, label_offset=(0.0, 0.25))
    draw_arrow(ax, 8.25, 2.35, 3.85, 1.05, "Replicate P2", color="#059669", style="--", lw=1.5, rad=-0.28, label_offset=(0.0, -0.82))

    # Client <-> Coordinator arrows
    draw_arrow(ax, 1.35, 3.55, 3.78, 5.1, "GetMetadata", color="#64748b", style=":", lw=1.4, label_offset=(-0.35, 0.15))
    draw_arrow(ax, 10.65, 3.55, 8.22, 5.1, "JoinGroup / Commit", color="#64748b", style=":", lw=1.4, label_offset=(0.35, 0.15))

    # Legend at bottom
    ax.text(6.0, 0.2, "Solid = Client Produce/Fetch (gRPC)   |   Green Dashed = Leader-Follower Log Replication & ISR Ack   |   Orange Dashed = Leases & Epoch Fencing",
            ha="center", va="center", fontsize=8.5, color="#334155")

    plt.tight_layout()
    plt.savefig(os.path.join(OUT_DIR, "architecture.png"), dpi=200, bbox_inches="tight")
    plt.close(fig)


def make_storage_diagram():
    fig, ax = plt.subplots(figsize=(11.5, 5.2))
    ax.set_xlim(0, 11.5)
    ax.set_ylim(0, 5.2)
    ax.axis("off")

    ax.text(5.75, 4.85, "Segmented Storage Engine & Binary Record Layout", ha="center", va="center", fontsize=13.5, fontweight="bold", color="#0f172a")

    # Partition Directory Box
    outer = FancyBboxPatch((0.3, 2.1), 10.9, 2.35, boxstyle="round,pad=0.02,rounding_size=0.05",
                           facecolor="#f8fafc", edgecolor="#334155", linewidth=1.6, zorder=1)
    ax.add_patch(outer)
    ax.text(5.75, 4.2, "Partition Directory: data/<broker-id>/topics/<topic>/partition-<id>/", ha="center", va="center", fontsize=10, fontweight="bold", color="#1e293b")

    # Segment 0 (Closed)
    draw_box(ax, 0.6, 3.05, 3.1, 0.85, "00000000000000000000.log", "Closed Segment (Offsets 0..999)", facecolor="#e2e8f0", edgecolor="#64748b", title_size=9, sub_size=8)
    draw_box(ax, 0.6, 2.25, 3.1, 0.65, "00000000000000000000.index", "Sparse Index (16B entries / 4KB)", facecolor="#fef3c7", edgecolor="#d97706", title_size=8.5, sub_size=7.5)

    # Segment 1 (Active)
    draw_box(ax, 4.2, 3.05, 3.3, 0.85, "00000000000000001000.log", "Active Segment (Append + fsync)", facecolor="#dbeafe", edgecolor="#2563eb", title_size=9, sub_size=8)
    draw_box(ax, 4.2, 2.25, 3.3, 0.65, "00000000000000001000.index", "Binary Search Offset -> BytePos", facecolor="#fef3c7", edgecolor="#d97706", title_size=8.5, sub_size=7.5)

    # Watermark Box
    draw_box(ax, 8.0, 2.3, 2.9, 1.55, "Partition State",
             "Log End Offset (LEO) = 1250\nHigh Watermark (HW) = 1248\n\nConsumers read <= HW\nReplicas read <= LEO",
             facecolor="#dcfce7", edgecolor="#16a34a", title_size=10, sub_size=8.2)

    draw_arrow(ax, 3.72, 3.47, 4.18, 3.47, "Roll", color="#2563eb", lw=1.6, label_offset=(0, 0.22))

    # Bottom: Binary Record Layout
    ax.text(5.75, 1.65, "On-Disk Binary Record Frame (pkg/storage/record.go)", ha="center", va="center", fontsize=11, fontweight="bold", color="#0f172a")
    fields = [
        ("CRC32\n(4B)", 1.1, "#fee2e2", "#dc2626"),
        ("PayloadLen\n(4B)", 1.3, "#ffedd5", "#ea580c"),
        ("Offset\n(8B)", 1.4, "#dbeafe", "#2563eb"),
        ("Timestamp\n(8B)", 1.5, "#e0e7ff", "#4f46e5"),
        ("KeyLen\n(4B)", 1.1, "#f3e8ff", "#7c3aed"),
        ("Key Bytes\n(Var)", 1.5, "#fae8ff", "#a21caf"),
        ("ValLen\n(4B)", 1.1, "#dcfce7", "#16a34a"),
        ("Value Bytes\n(Var)", 1.55, "#d1fae5", "#059669"),
    ]
    cx = 0.3
    for label, w, fc, ec in fields:
        draw_box(ax, cx, 0.45, w, 0.85, label, "", facecolor=fc, edgecolor=ec, title_size=8.5)
        cx += w + 0.05

    plt.tight_layout()
    plt.savefig(os.path.join(OUT_DIR, "storage_layout.png"), dpi=200, bbox_inches="tight")
    plt.close(fig)


def make_epoch_fencing_diagram():
    fig, ax = plt.subplots(figsize=(11.5, 5.5))
    ax.set_xlim(0, 11.5)
    ax.set_ylim(0, 5.5)
    ax.axis("off")

    ax.text(5.75, 5.2, "Safe Leader Failover & Epoch Fencing Timeline (No Split-Brain)", ha="center", va="center", fontsize=13.5, fontweight="bold", color="#0f172a")

    actors = [
        ("Producer", 1.3, "#dbeafe", "#2563eb"),
        ("Broker 1\n(Old Leader)", 4.1, "#fee2e2", "#dc2626"),
        ("Coordinator\n(Consensus)", 7.1, "#fef3c7", "#d97706"),
        ("Broker 2\n(Follower->Leader)", 10.1, "#dcfce7", "#16a34a"),
    ]
    for name, ax_x, fc, ec in actors:
        draw_box(ax, ax_x - 0.9, 4.3, 1.8, 0.6, name, "", facecolor=fc, edgecolor=ec, title_size=9)
        ax.plot([ax_x, ax_x], [0.4, 4.3], linestyle="--", color="#94a3b8", linewidth=1.3, zorder=1)

    # Sequence steps
    steps = [
        (1.3, 4.1, 3.85, "1. Produce (Epoch 1) -> OK", "#2563eb", "-"),
        (4.1, 10.1, 3.45, "2. SyncReplica + Ack HW", "#059669", "--"),
        (4.1, 4.1, 2.95, "", "#dc2626", "-"),
        (7.1, 10.1, 2.40, "4. Lease Expired -> Promote B2 (Epoch = 2)", "#d97706", "-"),
        (1.3, 4.1, 1.65, "5. Zombie Produce (Stale Epoch 1) -> REJECTED!", "#dc2626", "-"),
        (1.3, 10.1, 0.90, "6. Refresh Metadata & Produce (Epoch 2) -> OK", "#16a34a", "-"),
    ]

    for x1, x2, y, lbl, col, st in steps:
        if x1 != x2:
            draw_arrow(ax, x1, y, x2, y, lbl, color=col, style=st, lw=1.8, label_offset=(0, 0.16))
        else:
            ax.text(x1, y, "3. Broker 1 Frozen / Isolated\n(SIGSTOP / Network Partition)", ha="center", va="center",
                    fontsize=8.2, fontweight="bold", color="#991b1b",
                    bbox=dict(boxstyle="round,pad=0.3", facecolor="#fee2e2", edgecolor="#dc2626", lw=1.4), zorder=5)

    plt.tight_layout()
    plt.savefig(os.path.join(OUT_DIR, "epoch_fencing.png"), dpi=200, bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    make_architecture_diagram()
    make_storage_diagram()
    make_epoch_fencing_diagram()
    print(f"✓ Generated 3 technical diagrams in {OUT_DIR}")
