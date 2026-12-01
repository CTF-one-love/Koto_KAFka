"""CAT-FKA: a deterministic, offline Kafka-inspired animation.
Run: python animate.py (Python 3.10+, Pillow)
This is a teaching simulation, not a Kafka client or benchmark.
"""
from pathlib import Path
from dataclasses import dataclass
import math
import argparse
from PIL import Image, ImageDraw, ImageFont

W, H = 1040, 600
FPS = 12
DURATION = 14
BG = '#101822'
PANEL = '#172432'
LINE = '#34485a'
WHITE = '#eaf2f8'
MUTED = '#9aafbf'
COLORS = ('#79e5bf', '#ffc879', '#a8a9ff')
Y = (246, 326, 406)
KEYS = ('A', 'B', 'C')


def font(size, bold=False, mono=False):
    names = (['DejaVuSansMono.ttf', 'consola.ttf', 'Menlo.ttc'] if mono else
             ['DejaVuSans-Bold.ttf', 'arialbd.ttf', 'Arial Bold.ttf'] if bold else
             ['DejaVuSans.ttf', 'arial.ttf', 'Arial.ttf'])
    for name in names:
        try:
            return ImageFont.truetype(name, size)
        except OSError:
            pass
    return ImageFont.load_default(size=size)

F = {k: font(s, b, m) for k,s,b,m in [('hero',42,True,False),('head',20,True,False),('body',15,False,False),('small',12,False,False),('mono',13,False,True),('big',24,True,False)]}

@dataclass(frozen=True)
class Record:
    partition: int
    offset: int
    send: float
    append: float
    fetch: float
    commit: float


def schedule():
    """Fixed key routing; per-partition FIFO fetch; P2 stalls temporarily."""
    records = []
    previous_commit = [0.0] * 3
    for n in range(18):
        p = n % 3
        send = 0.65 + n * 0.45
        append = send + 0.55
        fetch = max(append + 0.35, previous_commit[p] + 0.08)
        if p == 2 and 3.0 <= fetch < 8.0:
            fetch = 8.0
        commit = fetch + 0.60
        previous_commit[p] = commit
        records.append(Record(p, n // 3, send, append, fetch, commit))
    return records

RECORDS = schedule()


def rr(d, xy, radius=14, fill=PANEL, outline=None, width=1):
    d.rounded_rectangle(xy, radius=radius, fill=fill, outline=outline, width=width)


def txt(d, xy, text, key='body', color=WHITE, anchor=None):
    d.text(xy, text, font=F[key], fill=color, anchor=anchor)


def route(d, points, color=LINE, width=2):
    d.line(points, fill=color, width=width, joint='curve')
    x,y = points[-1]; px,py = points[-2]
    a = math.atan2(y-py,x-px)
    d.polygon([(x,y),(x-7*math.cos(a-.55),y-7*math.sin(a-.55)),(x-7*math.cos(a+.55),y-7*math.sin(a+.55))],fill=color)


def cat(d, x, y, color, sleeping=False, scale=1):
    """Vector mascot drawn entirely with Pillow primitives."""
    def pt(a,b): return (x+a*scale,y+b*scale)
    def ell(a,b,c,e,fill): d.ellipse((*pt(a,b),*pt(c,e)),fill=fill)
    d.polygon([pt(-27,-10),pt(-27,-37),pt(-7,-24),pt(7,-24),pt(27,-37),pt(27,-10)], fill=color)
    d.polygon([pt(-23,-19),pt(-23,-30),pt(-13,-23)],fill='#d88e98')
    d.polygon([pt(23,-19),pt(23,-30),pt(13,-23)],fill='#d88e98')
    ell(-30,-25,30,27,color)
    for a in [-12,12]:
        if sleeping: d.line([pt(a-5,-2),pt(a,1),pt(a+5,-2)],fill=BG,width=max(1,int(2*scale)))
        else: ell(a-2.8,-5,a+2.8,2,BG)
    d.polygon([pt(-3,6),pt(3,6),pt(0,10)],fill='#bb6b79')
    d.line([pt(-6,13),pt(0,10),pt(6,13)], fill=BG,width=max(1,int(1.5*scale)))
    for s in (-1,1):
        for yy in (8,13): d.line([pt(s*20,yy),pt(s*34,yy-3)],fill=color,width=max(1,int(2*scale)))


def packet(d,x,y,p,offset):
    rr(d,(x-17,y-11,x+17,y+11),6,COLORS[p])
    txt(d,(x,y),f'{KEYS[p]}{offset}','small',BG,'mm')


def lerp_path(points, u):
    lengths = [math.dist(a,b) for a,b in zip(points,points[1:])]
    distance = min(1,max(0,u))*sum(lengths)
    for (a,b),length in zip(zip(points,points[1:]),lengths):
        if distance <= length:
            q = distance / length if length else 0
            return (a[0]+(b[0]-a[0])*q,a[1]+(b[1]-a[1])*q)
        distance -= length
    return points[-1]


def stage(t):
    if t < 3.1: return '01 / PUBLISH', 'Same key, same partition. The log grows.', COLORS[0]
    if t < 8: return '02 / CONSUMER LAG', 'Meow-worker B is napping. P2 keeps collecting events.', COLORS[1]
    if t < 11.6: return '03 / CATCH UP', 'Back to work! Fetch, process, commit. No records are deleted.', COLORS[2]
    return '04 / ALL CAUGHT UP', 'Lag = 0. Records remain in the log until retention removes them.', COLORS[0]


def render(t):
    im = Image.new('RGB',(W,H),BG); d = ImageDraw.Draw(im)
    for x in range(16,W,24):
        for y in range(16,H,24): d.point((x,y),fill='#23303e')
    txt(d,(32,24),'CAT-FKA','hero')
    txt(d,(35,80),'Event streaming, but make it pawsome.','body',MUTED)
    rr(d,(785,30,1008,86),12,'#1c2a38',LINE)
    txt(d,(800,42),'TOPIC / cat.events','mono',COLORS[0]); txt(d,(800,65),'RF=1  |  3 partitions','small',MUTED)
    stage_name, message, accent = stage(t)
    rr(d,(32,117,1008,168),12,'#1d2c3b')
    d.rectangle((32,128,36,157), fill=accent)
    txt(d,(47,142),stage_name,'mono',accent,'lm'); txt(d,(260,142),message,'body',WHITE,'lm')
    # Column panels
    rr(d,(32,187,190,477),18,PANEL,LINE)
    rr(d,(264,187,706,477),18,PANEL,LINE)
    rr(d,(791,187,1008,477),18,PANEL,LINE)
    txt(d,(48,200),'PRODUCER','small',MUTED)
    txt(d,(280,200),'KAFKA CLUSTER  /  APPEND-ONLY LOG','small',MUTED)
    txt(d,(806,200),'CONSUMER GROUP / meow','small',MUTED)
    produced = sum(r.append <= t for r in RECORDS)
    committed = sum(r.commit <= t for r in RECORDS)
    sleepy = 3.1 <= t < 8
    cat(d,111,294,'#e0eaf2',scale=1.1)
    txt(d,(111,345),'event-paws','head',WHITE,'mm')
    txt(d,(111,370),'publish(key, value)','small',MUTED,'mm')
    rr(d,(49,397,173,444),9,'#203342')
    txt(d,(111,409),'APPENDED','small',MUTED,'mt'); txt(d,(111,429),f'{produced:02d} / 18','mono',COLORS[0],'mm')
    # Workers (each partition belongs to exactly one consumer in group)
    for j,(cy,name,parts) in enumerate([(286,'meow-worker A','P0 + P1'),(404,'meow-worker B','P2')]):
        rr(d,(803,cy-53,996,cy+53),12,'#203140')
        cat(d,836,cy-1,'#91d5dd' if j==0 else '#e4bbf7',sleepy and j==1,.70)
        txt(d,(868,cy-26),name,'small',WHITE)
        txt(d,(868,cy-6),parts,'mono',MUTED)
        txt(d,(868,cy+16),'Zzz... on break' if j==1 and sleepy else 'fetch / commit','small',COLORS[1] if j==1 and sleepy else COLORS[0])
    paths = [([(190,330),(218,330),(218,y),(264,y)], [(706,y),(753,y),(753,286 if p<2 else 404),(803,286 if p<2 else 404)]) for p,y in enumerate(Y)]
    for in_path,out_path in paths:
        route(d,in_path,LINE); route(d,out_path,LINE)
    for p,y in enumerate(Y):
        rr(d,(276,y-23,694,y+49),10,'#121e2a')
        txt(d,(287,y-14),f'P{p} / broker {p+1}','mono',COLORS[p])
        log = [r for r in RECORDS if r.partition==p and r.append<=t]
        count = sum(r.partition==p and r.commit<=t for r in RECORDS)
        lag = len(log)-count
        txt(d,(683,y-13),f'next {count}  |  lag {lag}','mono',COLORS[1] if lag else MUTED,'rt')
        for i in range(6):
            x=288+i*65
            rr(d,(x,y+8,x+54,y+37),5,'#1d2b38',LINE)
            if i<len(log):
                done=i<count
                rr(d,(x,y+8,x+54,y+37),5,'#28443e' if done else COLORS[p])
                txt(d,(x+27,y+22),f'{KEYS[p]}:{i}','mono', '#b0e8d4' if done else BG,'mm')
                if done: d.line((x+44,y+30,x+48,y+34,x+52,y+27),fill='#79e5bf',width=2)
    for p,(in_path,out_path) in enumerate(paths):
        for r in RECORDS:
            if r.partition != p: continue
            if r.send<=t<r.append:
                x,yy=lerp_path(in_path,(t-r.send)/(r.append-r.send)); packet(d,x,yy,p,r.offset)
            if r.fetch<=t<r.commit:
                x,yy=lerp_path(out_path,(t-r.fetch)/(r.commit-r.fetch)); packet(d,x,yy,p,r.offset)
    # Footer: live counters and legend
    rr(d,(32,493,1008,568),14,'#1b2b39',LINE)
    for x,label,value,c in [(50,'LOG RECORDS',produced,WHITE),(193,'COMMITTED',committed,COLORS[0]),(336,'TOTAL LAG',produced-committed,COLORS[1] if produced>committed else COLORS[0])]:
        txt(d,(x,505),label,'small',MUTED); txt(d,(x,526),f'{value:02d}','big',c)
    d.line((470,508,470,552),fill=LINE,width=1)
    rr(d,(491,512,507,528),4,COLORS[1]); txt(d,(516,520),'pending','small',MUTED,'lm')
    rr(d,(602,512,618,528),4,'#28443e'); txt(d,(627,520),'committed / retained','small',MUTED,'lm')
    txt(d,(490,543),'Illustrative simulation  •  not a live Kafka broker','small',MUTED)
    rr(d,(32,581,1008,586),2,LINE)
    if t>0: rr(d,(32,581,32+976*t/DURATION,586),2,accent)
    return im


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path(__file__).parent/'assets'/'catfka.gif')
    parser.add_argument('--fps',type=int,default=FPS,choices=range(5,25),metavar='5–24')
    args=parser.parse_args(); args.output.parent.mkdir(parents=True,exist_ok=True)
    # A shared adaptive palette reduces flicker between frames.
    palette=render(6).quantize(colors=256)
    frames=[render(i/args.fps).quantize(palette=palette,dither=Image.Dither.NONE) for i in range(DURATION*args.fps)]
    frames[0].save(args.output,save_all=True,append_images=frames[1:],duration=round(1000/args.fps),loop=0,optimize=True,disposal=1)
    print(f'Saved {args.output} ({len(frames)} frames)')

if __name__=='__main__': main()
