<div align="center">

# CAT-FKA 🐾

**Event streaming, but make it pawsome.**

A little Python animation about Apache Kafka, sleepy consumers and the beauty of offsets.

![CAT-FKA animation: producer, partitions, consumer group and lag](assets/catfka.gif)

![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-79e5bf?style=flat-square&logo=python&logoColor=white)
![Pillow](https://img.shields.io/badge/Rendering-Pillow-a8a9ff?style=flat-square)
![Offline simulation](https://img.shields.io/badge/Mode-Simulation-ffc879?style=flat-square)

</div>

## The story

A producer sends 18 events into `cat.events`. Three partition leaders store the records. Two cats in the same consumer group fetch them. Everything goes smoothly until one cat decides it's nap time.

| Scene | What's happening |
| --- | --- |
| Publish | The producer routes keys A, B and C to fixed partitions. Records receive per-partition offsets. |
| Consumer lag | Worker B stops fetching P2; the producer keeps publishing. Lag grows. |
| Catch up | Worker B wakes up and processes P2 in offset order. The committed offset advances. |
| All caught up | Lag is zero, but all 18 records are still in the topic log. |

## What's under the hood?

- **Producer:** emits records with a key and a partition-local offset (the offset is assigned on append in real Kafka).
- **Topic:** `cat.events`, three partitions with one leader each on three brokers (replication factor 1 for clarity).
- **Consumer group:** `meow`, worker A owns P0 and P1, worker B owns P2.
- **Committed offset:** the next offset to resume from, not a deletion marker.
- **Consumer lag:** log end offset minus committed offset, summed across partitions.

Kafka retains records according to its configured retention/cleanup policy, independently of consumption. Ordering is per partition, not across the whole topic. The visual uses fixed key routing, static assignments, scheduled fetches and commits. It is an educational simulation; there is no real Kafka connection, network traffic, replication, consumer rebalance, or measured throughput. Worker B pauses fetching but stays in the group. In production, group membership depends on polling and heartbeat settings.

## Run locally

Python 3.10 or later is required. No Docker or Kafka installation needed.

```bash
python -m venv .venv
```

Activate the environment on Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

On Linux/macOS:

```bash
source .venv/bin/activate
```

Generate the GIF:

```bash
python -m pip install -r requirements.txt
python animate.py
```

The animation is saved to `assets/catfka.gif` (1040 × 600, 168 frames at the default 12 FPS, roughly 14 seconds, loops forever).

Custom output:

```bash
python animate.py --fps 20 --output assets/custom.gif
```

Check the simulation:

```bash
python -m unittest -v
```

## Project layout

```text
catfka/
├── animate.py           # simulation + vector rendering + GIF export
├── test_animate.py      # model invariants
├── requirements.txt
├── .gitignore
├── README.md
└── assets/
    ├── catfka.gif       # ready for GitHub Markdown
    └── preview.png      # static preview
```

## Embed in Markdown

In this repository:

```markdown
![CAT-FKA](assets/catfka.gif)
```

In another repository or a GitHub profile README, replace `YOUR_USERNAME` with your GitHub login after publishing on branch `main`:

```markdown
![CAT-FKA](https://raw.githubusercontent.com/YOUR_USERNAME/catfka/main/assets/catfka.gif)
```

---

*No cats were harmed in the making of this event stream. One did take a nap.*
