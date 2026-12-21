"""Authoring format: each contrast set has a primer and four distinct retrieval cues.
A foil's explanation teaches its actual use, independent of the shuffled letter.
"""
import json
import sys
from collections import Counter
from pathlib import Path
from worked import exercises
from lab import problems

topics, cards, stems = {}, [], set()
def add(topic, family, kind, stem, figure, note, choices, parameter=0, cues=None):
    assert topic in topics and stem not in stems, (topic, stem)
    stems.add(stem)
    assert len(choices) == len({str(a).strip().lower() if isinstance(a,str) else a for a, _ in choices}) == 4, (stem, choices)
    assert all(str(a).strip() and len(b) >= 15 for a, b in choices), stem
    cards.append(dict(id=family+'-'+str(sum(c['family']==family for c in cards)), topic=topic,
                      family=family, kind=kind, stem=stem, figure=figure, note=note, parameter=parameter,
                      answers=[dict(text=str(a), why=b, cue=(cues or {}).get(a)) for a,b in choices]))

for ch in range(1,11):
    rows = []
    for line in Path(__file__).with_name(f'{ch:02}.txt').read_text().splitlines():
        if not line.strip(): continue
        if line.startswith('#'):
            assert not rows
            topic,title=line[1:].split(' ',1)
            assert topic not in topics and int(topic.split('.')[0]) == ch
            topics[topic]=dict(title=title, lessons=[])
        elif line.startswith('@'):
            assert not rows
            name,note=line[1:].split('|')
            topics[topic]['lessons'].append(dict(name=name, body=note))
        else:
            a,q,why=line.split('|')
            rows.append((a,q,why))
            if len(rows)==4:
                for i,(answer,question,reason) in enumerate(rows):
                    choices=[(answer,reason)]+[(x,z) for x,y,z in rows if x!=answer]
                    add(topic,topic+'-c'+str(len(topics[topic]['lessons']))+str(i),
                        'Concept',question,'',note,choices,cues={x:y for x,y,_ in rows if x!=answer})
                rows=[]
    assert not rows
assert set(topics)=={f'{c}.{s}' for c in range(1,11) for s in range(1,7)}
for block in Path(__file__).with_name('guides.txt').read_text().strip().split('#')[1:]:
    heading, rule, scene, first, second = block.strip().splitlines()
    topic, name = heading.split('|')
    assert 'guide' not in topics[topic]
    topics[topic]['guide'] = dict(name=name,body=rule)
    for i, row in enumerate((first, second)):
        prompt,*values = row.split('|')
        assert len(values)==8, row
        add(topic,topic+'-case'+str(i),'Case',scene+'\n\n'+prompt,'',rule,list(zip(values[::2],values[1::2])))
exercises(add)
problems(add)
# Append only. Previously saved attempts and backups use the original IDs.
# A workshop has a revealable example and a separately scored transfer problem.
for block in Path(__file__).with_name('workshops.txt').read_text().strip().split('#')[1:]:
    heading, prompt, solution, trap, stem, hint, *options = block.strip().splitlines()
    topic, name, first, second = heading.split('|')
    assert topic in topics and 'workshop' not in topics[topic], heading
    assert all(field.strip() for field in (name, prompt, solution, trap, stem, hint)), heading
    assert prompt != stem and len(options) == 4, heading
    # Resolve the two named prerequisite concepts within this section only.
    concepts = {c['answers'][0]['text']: c['id'] for c in cards
                if c['topic'] == topic and c['kind'] == 'Concept'}
    assert first != second and first in concepts and second in concepts, heading
    topics[topic]['workshop'] = dict(name=name, prompt=prompt, solution=solution, trap=trap,
                                     warmup=[concepts[first], concepts[second]])
    add(topic, topic+'-challenge', 'Challenge', stem, '', hint, [row.split('|') for row in options])

for t in topics:
    assert 'workshop' in topics[t]
    assert 'guide' in topics[t]
    assert sum(c['kind']=='Case' and c['topic']==t for c in cards)==2

out=Path(sys.argv[1])
out.mkdir(parents=True,exist_ok=True)
report=['# Offline bank',f'{len(cards)} questions across {len(set(c["family"] for c in cards))} families.',
        str(dict(Counter(c['kind'] for c in cards))),'','Topic | Questions | Families','---|---:|---:']
for t,v in topics.items():
    group=[c for c in cards if c['topic']==t]
    families=len(set(c['family'] for c in group))
    assert len(group)>=14 and families>=8 and len(v['lessons'])>=2
    report.append(f'{t} {v["title"]} | {len(group)} | {families}')
print('\n'.join(report))
(out.parent.parent/'coverage.md').write_text('\n'.join(report))
(out/'bank.json').write_text(json.dumps(dict(topics=topics,cards=cards),ensure_ascii=False))
