"""FlowLog input declarations and deterministic correctness fixtures."""

import random


INPUT = '.decl Arc(x: int32,y: int32)\n.input Arc\n'
DEGREES = '''
.decl OutDeg(x: int32,k: int32)
.decl InDeg(x: int32,k: int32)
OutDeg(x,count : {Arc(x,y)}) :- Arc(x,_).
InDeg(y,count : {Arc(x,y)}) :- Arc(_,y).
'''


def graph_fixtures(random_graphs=6, seed=42):
    graphs = [
        ('empty', []),
        ('singleton_loop', [(7, 7)]),
        ('directed_cycle_with_sink', [(0, 1), (1, 2), (2, 3), (3, 4), (4, 0), (0, 5)]),
        ('complete_with_loops', [(a, b) for a in range(4) for b in range(4)]),
        ('nonfunctional_projection_duplicates', [(0, 1), (0, 2), (1, 2), (3, 1), (3, 2),
                                                (2, 4), (1, 4), (4, 0), (4, 3), (0, 1)]),
        ('starfish_sink_center', [(a, (a + 1) % 5) for a in range(5)] + [(a, 5) for a in range(5)]),
    ]
    rng = random.Random(seed)
    for index in range(random_graphs):
        probability = (.25, .55, .8)[index % 3]
        vertices = 4 + index % 2
        edges = [(a, b) for a in range(vertices) for b in range(vertices)
                 if rng.random() < probability]
        graphs.append((f'random_{index}', edges))
    return graphs
