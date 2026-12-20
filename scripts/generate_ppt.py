#!/usr/bin/env python3
import os
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN
from pptx.enum.shapes import MSO_SHAPE

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT_PPT = os.path.join(BASE_DIR, "Presentation.pptx")

# Color Palette
NAVY = RGBColor(15, 23, 42)        # #0F172A
BLUE = RGBColor(37, 99, 235)       # #2563EB
INDIGO = RGBColor(79, 70, 229)     # #4F46E5
GREEN = RGBColor(22, 163, 74)      # #16A34A
AMBER = RGBColor(217, 119, 6)      # #D97706
RED = RGBColor(220, 38, 38)        # #DC2626
SLATE = RGBColor(71, 85, 105)      # #475569
LIGHT_BG = RGBColor(248, 250, 252) # #F8FAFC
BORDER = RGBColor(203, 213, 225)   # #CBD5E1
WHITE = RGBColor(255, 255, 255)
LIGHT_BLUE = RGBColor(219, 234, 254)
LIGHT_GREEN = RGBColor(220, 252, 231)
LIGHT_AMBER = RGBColor(254, 243, 199)
LIGHT_RED = RGBColor(254, 226, 226)

TOTAL_SLIDES = 7


def new_prs():
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    return prs


def add_header(slide, title, subtitle="", slide_num=None):
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(0.12))
    bar.fill.solid()
    bar.fill.fore_color.rgb = BLUE
    bar.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.6), Inches(0.28), Inches(11.5), Inches(0.6))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    p = tf.paragraphs[0]
    p.text = title
    p.font.name = "Calibri"
    p.font.size = Pt(28)
    p.font.bold = True
    p.font.color.rgb = NAVY

    if subtitle:
        sb = slide.shapes.add_textbox(Inches(0.6), Inches(0.82), Inches(12.0), Inches(0.35))
        stf = sb.text_frame
        stf.word_wrap = True
        stf.margin_left = stf.margin_right = stf.margin_top = stf.margin_bottom = 0
        sp = stf.paragraphs[0]
        sp.text = subtitle
        sp.font.name = "Calibri"
        sp.font.size = Pt(14)
        sp.font.color.rgb = SLATE

    line = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.6), Inches(1.22), Inches(12.133), Inches(0.02))
    line.fill.solid()
    line.fill.fore_color.rgb = BORDER
    line.line.fill.background()

    ft = slide.shapes.add_textbox(Inches(0.6), Inches(7.05), Inches(9.0), Inches(0.3))
    fp = ft.text_frame.paragraphs[0]
    fp.text = "Project #28: Kafka-Inspired Distributed Event Log  |  Team No. 3 (Vipin Yadav)"
    fp.font.name = "Calibri"
    fp.font.size = Pt(10.5)
    fp.font.color.rgb = SLATE

    if slide_num is not None:
        sn = slide.shapes.add_textbox(Inches(11.7), Inches(7.05), Inches(1.0), Inches(0.3))
        sp2 = sn.text_frame.paragraphs[0]
        sp2.text = f"{slide_num} / {TOTAL_SLIDES}"
        sp2.alignment = PP_ALIGN.RIGHT
        sp2.font.name = "Calibri"
        sp2.font.size = Pt(10.5)
        sp2.font.bold = True
        sp2.font.color.rgb = SLATE


def add_card(slide, x, y, w, h, title, bullets, accent_color=BLUE, bg_color=LIGHT_BG, title_size=16, body_size=12.5):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    card.adjustments[0] = 0.04
    card.fill.solid()
    card.fill.fore_color.rgb = bg_color
    card.line.color.rgb = BORDER
    card.line.width = Pt(1)

    stripe = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(y + 0.12), Inches(0.08), Inches(h - 0.24))
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = accent_color
    stripe.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(x + 0.22), Inches(y + 0.14), Inches(w - 0.34), Inches(h - 0.24))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0

    p = tf.paragraphs[0]
    p.text = title
    p.font.name = "Calibri"
    p.font.size = Pt(title_size)
    p.font.bold = True
    p.font.color.rgb = NAVY
    p.space_after = Pt(6)

    for b in bullets:
        bp = tf.add_paragraph()
        bp.text = f"•  {b}"
        bp.font.name = "Calibri"
        bp.font.size = Pt(body_size)
        bp.font.color.rgb = SLATE
        bp.space_after = Pt(5)


def build_presentation():
    prs = new_prs()
    blank = prs.slide_layouts[6]

    # ---------------------------------------------------------
    # SLIDE 1: TITLE SLIDE
    # ---------------------------------------------------------
    s1 = prs.slides.add_slide(blank)
    bg = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
    bg.fill.solid()
    bg.fill.fore_color.rgb = NAVY
    bg.line.fill.background()

    stripe = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.85), Inches(1.45), Inches(0.12), Inches(4.5))
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = BLUE
    stripe.line.fill.background()

    eb = s1.shapes.add_textbox(Inches(1.2), Inches(1.45), Inches(10.5), Inches(0.45))
    ep = eb.text_frame.paragraphs[0]
    ep.text = "DISTRIBUTED SYSTEMS  |  PROJECT #28  |  TEAM NO. 3"
    ep.font.name = "Calibri"
    ep.font.size = Pt(15)
    ep.font.bold = True
    ep.font.color.rgb = RGBColor(96, 165, 250)

    tt = s1.shapes.add_textbox(Inches(1.2), Inches(2.0), Inches(11.0), Inches(1.8))
    ttf = tt.text_frame
    ttf.word_wrap = True
    tp = ttf.paragraphs[0]
    tp.text = "Kafka-Inspired Distributed Event Log"
    tp.font.name = "Calibri"
    tp.font.size = Pt(44)
    tp.font.bold = True
    tp.font.color.rgb = WHITE

    sub = ttf.add_paragraph()
    sub.text = "Fault-Tolerant Partitioned Storage, ISR Replication, Epoch Fencing & Consumer Groups"
    sub.font.name = "Calibri"
    sub.font.size = Pt(20)
    sub.font.color.rgb = RGBColor(203, 213, 225)
    sub.space_before = Pt(12)

    meta = s1.shapes.add_textbox(Inches(1.2), Inches(4.55), Inches(10.5), Inches(1.4))
    mtf = meta.text_frame
    mtf.word_wrap = True
    m1 = mtf.paragraphs[0]
    m1.text = "Team Member:  Vipin Yadav"
    m1.font.name = "Calibri"
    m1.font.size = Pt(18)
    m1.font.bold = True
    m1.font.color.rgb = WHITE
    m1.space_after = Pt(10)

    m2 = mtf.add_paragraph()
    m2.text = "Built with Go 1.23  •  gRPC & Protocol Buffers  •  Python 3  •  Docker Compose"
    m2.font.name = "Calibri"
    m2.font.size = Pt(14)
    m2.font.color.rgb = RGBColor(148, 163, 184)

    # ---------------------------------------------------------
    # SLIDE 2: PROBLEM STATEMENT & WHAT WE BUILT
    # ---------------------------------------------------------
    s2 = prs.slides.add_slide(blank)
    add_header(s2, "Problem Statement & What We Built",
               "Designing a reliable, ordered, crash-safe distributed event streaming engine from scratch", 2)

    add_card(s2, 0.6, 1.48, 5.9, 5.25, "Problem Statement", [
        "High-throughput applications require durable, strictly ordered event streams that outlive individual machine failures.",
        "Single-node logs cannot scale horizontally or survive disk/host crashes without losing committed data.",
        "Naïve multi-broker replication introduces critical distributed systems hazards:",
        "Split-brain: two brokers simultaneously acting as partition leader after network pauses.",
        "Dirty reads: consumers reading uncommitted entries later lost during failover.",
        "Consumer replay storms: losing track of progress when consumers restart or scale."
    ], accent_color=RED, bg_color=LIGHT_RED, title_size=18, body_size=13.5)

    add_card(s2, 6.8, 1.48, 5.9, 5.25, "What We Built (Kafka-Lite)", [
        "3-Broker Distributed Cluster in Go communicating over gRPC & Protocol Buffers.",
        "Custom Segmented Disk Storage with sparse offset indexes, CRC32 checksums, and fsync durability.",
        "Key-Based Producer Routing (FNV-1a hash) preserving strict per-key ordering.",
        "Leader/Follower ISR Replication with High Watermark read isolation.",
        "Consensus-Backed Ownership Coordinator enforcing time-bounded leases and epoch fencing.",
        "Self-Healing Consumer Groups with automatic rebalancing and durable offset commits."
    ], accent_color=BLUE, bg_color=LIGHT_BLUE, title_size=18, body_size=13.5)

    # ---------------------------------------------------------
    # SLIDE 3: SYSTEM ARCHITECTURE
    # ---------------------------------------------------------
    s3 = prs.slides.add_slide(blank)
    add_header(s3, "System Architecture",
               "Three-tier distributed design: Consensus Coordinator, 3-Broker Cluster, and Client SDKs", 3)

    arch_img = os.path.join(BASE_DIR, "docs", "diagrams", "architecture.png")
    s3.shapes.add_picture(arch_img, Inches(0.45), Inches(1.42), width=Inches(8.5))

    add_card(s3, 9.15, 1.45, 3.6, 1.65, "Ownership Coordinator (:8000)", [
        "Tracks live brokers & partition leaders",
        "Manages 2000ms leases & epochs",
        "Coordinates consumer groups & offsets"
    ], accent_color=AMBER, bg_color=LIGHT_AMBER, title_size=14.5, body_size=11.5)

    add_card(s3, 9.15, 3.28, 3.6, 1.65, "Broker Cluster (:9091–:9093)", [
        "Stores partitioned append-only logs",
        "Validates LeaderEpoch on every write",
        "Runs follower sync & ack loops"
    ], accent_color=BLUE, bg_color=LIGHT_BLUE, title_size=14.5, body_size=11.5)

    add_card(s3, 9.15, 5.10, 3.6, 1.65, "Producer & Consumer Clients", [
        "FNV-1a key hashing + failover retries",
        "Group heartbeats & partition rebalance",
        "Reads strictly capped at High Watermark"
    ], accent_color=GREEN, bg_color=LIGHT_GREEN, title_size=14.5, body_size=11.5)

    # ---------------------------------------------------------
    # SLIDE 4: WORKING EXPLANATION (1/2) - STORAGE & ROUTING
    # ---------------------------------------------------------
    s4 = prs.slides.add_slide(blank)
    add_header(s4, "How It Works (1/2): Disk Storage & Key Routing",
               "Segmented append-only logs, binary-search sparse indexing, and deterministic partitioning", 4)

    stor_img = os.path.join(BASE_DIR, "docs", "diagrams", "storage_layout.png")
    s4.shapes.add_picture(stor_img, Inches(2.55), Inches(1.38), height=Inches(3.65))

    add_card(s4, 0.6, 5.20, 3.85, 1.68, "Segmented Log & Recovery", [
        "Rolls .log/.index files at 10MB cap",
        "CRC32-C verified; partial tails truncated on crash",
        "fsync() on commit ensures disk durability"
    ], accent_color=BLUE, title_size=14, body_size=11.5)

    add_card(s4, 4.72, 5.20, 3.85, 1.68, "O(log M) Sparse Offset Index", [
        "16B entry (Offset, BytePos) every 4KB",
        "Binary search jumps directly near target offset",
        "Fast indexed reads without full-file scans"
    ], accent_color=AMBER, title_size=14, body_size=11.5)

    add_card(s4, 8.85, 5.20, 3.85, 1.68, "Key-Based Producer Routing", [
        "Partition = FNV-1a32(key) mod NumPartitions",
        "Same key always maps to same partition",
        "Monotonic offsets guarantee per-key order"
    ], accent_color=GREEN, title_size=14, body_size=11.5)

    # ---------------------------------------------------------
    # SLIDE 5: WORKING EXPLANATION (2/2) - REPLICATION, FENCING & GROUPS
    # ---------------------------------------------------------
    s5 = prs.slides.add_slide(blank)
    add_header(s5, "How It Works (2/2): Replication, Epoch Fencing & Consumer Groups",
               "Ensuring zero uncommitted reads, single-leader ownership, and seamless consumer recovery", 5)

    fence_img = os.path.join(BASE_DIR, "docs", "diagrams", "epoch_fencing.png")
    s5.shapes.add_picture(fence_img, Inches(2.85), Inches(1.36), height=Inches(3.45))

    add_card(s5, 0.6, 4.98, 3.85, 1.9, "ISR & High Watermark (HW)", [
        "Followers pull & ack records every 50ms",
        "HW advances to min acked offset across ISR",
        "Consumers only read <= HW (never dirty data)"
    ], accent_color=GREEN, title_size=14, body_size=11.5)

    add_card(s5, 4.72, 4.98, 3.85, 1.9, "Leases & Epoch Fencing", [
        "2000ms leader lease renewed via heartbeats",
        "Failover promotes ISR follower & Epoch++",
        "Stale-epoch zombie writes are rejected"
    ], accent_color=RED, title_size=14, body_size=11.5)

    add_card(s5, 8.85, 4.98, 3.85, 1.9, "Consumer Groups & Offsets", [
        "Partitions balanced round-robin on join/leave",
        "Processed offsets committed durably",
        "Restarted consumer resumes at offset + 1"
    ], accent_color=INDIGO, title_size=14, body_size=11.5)

    # ---------------------------------------------------------
    # SLIDE 6: EXPERIMENTAL RESULTS
    # ---------------------------------------------------------
    s6 = prs.slides.add_slide(blank)
    add_header(s6, "Experimental Results & Benchmarks",
               "Verified fault-tolerance outcomes alongside measured throughput and recovery latencies", 6)

    bench_img = os.path.join(BASE_DIR, "tests", "benchmark_results.png")
    s6.shapes.add_picture(bench_img, Inches(0.45), Inches(1.38), width=Inches(8.1))

    add_card(s6, 8.75, 1.42, 4.0, 1.72, "Fault-Tolerance Outcomes", [
        "Leader crash: 100/100 records survived",
        "Zombie leader write: fenced & rejected",
        "Consumer stop: rebalanced & resumed cleanly"
    ], accent_color=GREEN, bg_color=LIGHT_GREEN, title_size=14.5, body_size=11.5)

    add_card(s6, 8.75, 3.28, 4.0, 1.72, "Throughput Performance", [
        "Fetch: up to 276.4k rec/s (1KB) & 661.6 MB/s (4KB)",
        "Produce (strict fsync): 760 – 988 rec/s",
        "Write bandwidth scales to 2.97 MB/s at 4KB"
    ], accent_color=BLUE, bg_color=LIGHT_BLUE, title_size=14.5, body_size=11.5)

    add_card(s6, 8.75, 5.14, 4.0, 1.72, "Recovery & Rebalance Latency", [
        "Leader Failover: 2092.4 ms mean (2s lease)",
        "< 100 ms election & client retry overhead",
        "Consumer Rebalance + Resume: 0.9 ms"
    ], accent_color=AMBER, bg_color=LIGHT_AMBER, title_size=14.5, body_size=11.5)

    # ---------------------------------------------------------
    # SLIDE 7: CONCLUSION & FUTURE WORK
    # ---------------------------------------------------------
    s7 = prs.slides.add_slide(blank)
    add_header(s7, "Conclusion & Future Work",
               "Core distributed streaming guarantees achieved and next steps for production scale", 7)

    add_card(s7, 0.6, 1.48, 6.0, 2.55, "Stated System Guarantees", [
        "At-Least-Once Delivery: committed records (<= HW) are never lost across broker failovers.",
        "Strict Per-Partition Ordering: records within a partition follow monotonic offsets.",
        "Single Active Owner: lease TTLs and epoch fencing eliminate split-brain writes."
    ], accent_color=AMBER, bg_color=LIGHT_AMBER, title_size=16, body_size=12.5)

    add_card(s7, 0.6, 4.28, 6.0, 2.45, "Conclusion", [
        "Successfully built a complete Kafka-inspired event log from scratch in Go & Python.",
        "Demonstrated end-to-end durability, split-brain prevention, and sub-millisecond consumer rebalancing.",
        "Achieved high-speed indexed reads (up to 661.6 MB/s) and predictable ~2.1s leader failover."
    ], accent_color=GREEN, bg_color=LIGHT_GREEN, title_size=16, body_size=12.5)

    add_card(s7, 6.9, 1.48, 5.8, 5.25, "Future Enhancements", [
        "Multi-Node Consensus Quorum: Replicate coordinator state across a 3-node Raft or etcd cluster to remove the coordinator single point of failure.",
        "Group-Commit Batching: Amortize fsync() across concurrent producer batches to multiply durable write throughput.",
        "Log Compaction & Retention: Add background cleanup for expired or key-compacted segments.",
        "TLS & Authentication: Secure inter-broker replication and client RPC channels."
    ], accent_color=INDIGO, title_size=16, body_size=13)

    prs.save(OUT_PPT)
    print(f"✓ Generated 7-slide (5-10 min) presentation: {OUT_PPT}")


if __name__ == "__main__":
    build_presentation()
