"""Worked variants. Each distractor is paired with the error that produced it."""
def exercises(add):
    def q(t, tag, stem, rule, right, work, *wrong, fig='', kind='Numerical'):
        add(t,t+'-'+tag,kind,stem,fig,rule,[(right,work),*wrong])

    for n in range(3,11):
        v=6*n
        q('1.1','series',f'Find the current in amperes for this ideal {v} V loop.',
          'In series the same current flows everywhere. Add resistances before using I = V/R.',
          n,f'R = 2 + 4 = 6 Ω. Divide {v} V by 6 Ω to get {n} A.',
          (3*n,'Dividing by 2 Ω ignores the other resistor.'),(1.5*n,'Using 4 Ω alone ignores the 2 Ω drop.'),
          (4.5*n,'That treats the resistors as parallel branches, but there is no junction.'),
          fig=f'  ┌──[2 Ω]──[4 Ω]──┐\n  │                │\n  └──── + {v} V − ───┘',kind='Diagram')
        q('1.1','parallel',f'Two equal {2*n} Ω resistors are connected in parallel. Find the equivalent resistance in Ω.',
          'Add conductances for parallel paths. Equal parallel resistors divide R by the number of paths.',
          n,f'1/R = 2/{2*n}. Invert to get {n} Ω, below either branch value.',
          (4*n,'This is the sum for series wiring.'),(2*n,'A second conducting path reduces the equivalent resistance.'),
          (n/2,'This would require four equal branches.'))
        q('1.2','load',f'A Thévenin source has {4*n} V and {n} Ω series resistance. Find maximum load power in W.',
          'For a resistive source, maximum load power is Vth²/(4Rth).',
          4*n,f'Match the load to {n} Ω. I = {4*n}/{2*n} = 2 A, so I²R = 4 × {n} W.',
          (8*n,'This is total source power at the matched point. Half heats the internal resistance.'),
          (16*n,'This ignores internal voltage drop and puts full source voltage on the load.'),
          (2*n,'This is the matched load voltage in volts, not the power in watts.'))
        q('1.2','time',f'A {n} kΩ resistor charges a 20 μF capacitor from zero. Find one time constant in ms.',
          'An RC step reaches about 63% of its final change after τ = RC. A series RL current uses τ = L/R.',
          20*n,f'kΩ times μF gives 10³ × 10⁻⁶ seconds = ms. Multiply {n} by 20.',
          (100*n,'Five time constants describe near-completion of charging.'),(20*n*1000,'That is the numerical duration in microseconds.'),
          (2*n,'The product of the prefixes is 10⁻³, so no further factor of ten is needed.'))
        q('1.3','rms',f'A sine voltage is v(t) = {10*n}√2 sin(100πt) V. Find its RMS voltage.',
          'Sinusoidal RMS = peak / √2. The angular frequency affects period, not the peak-to-RMS ratio.',
          10*n,f'The peak coefficient is {10*n}√2. The √2 cancels on division.',
          (20*n,'This multiplies the peak by √2 instead of dividing.'),(0,'The signed average is zero. RMS is positive.'),
          (5*n,'Dividing by another two after converting peak to RMS halves the correct result.'))
        q('1.3','phase',f'A balanced star load has phase voltage {n*10} V RMS. What is line voltage to one decimal place?',
          'Three phase phasors are 120° apart. A line voltage is the vector difference of two phase voltages.',
          round(n*10*3**.5,1),f'Vline = √3 × Vphase = 1.73205 × {n*10} V. Round at the end.',
          (n*10,'Equality applies to the delta voltage relation.'),(n*20,'Twice the phase magnitude would need opposite phasors 180° apart.'),
          (round(n*10/3**.5,1),'Division converts a known star line voltage back to phase voltage.'))
        q('1.6','op',f'An ideal inverting stage has Rin = 2 kΩ, Rf = {n*2} kΩ and input 0.2 V. Output in volts with ample supply headroom?',
          'Negative feedback holds the summing node at virtual ground. Inverting gain = −Rf/Rin.',
          -n/5,f'Gain = −{n*2}/2 = −{n}. Multiply by 0.2 V to obtain −{n/5} V.',
          (n/5,'This misses the polarity reversal.'),((n+1)/5,'Gain 1 + Rf/Rin describes the non-inverting configuration.'),
          (-2*n/5,'You used the feedback resistance number without dividing by Rin.'))
        q('2.1','complement',f'Which eight-bit word encodes −{n+12} in two’s complement?',
          'Write the positive magnitude in the given width, invert every bit, then add one.',
          f'{244-n:08b}',f'{12+n:08b} becomes {243-n:08b} after inversion. Add one to obtain {244-n:08b}.',
          (f'{12+n:08b}','This is the original positive magnitude.'),(f'{243-n:08b}','This is one’s complement. Add one more.'),
          (f'{140+n:08b}','Setting the sign bit alone gives sign-magnitude notation here.'))
        q('2.2','mux',f'A single {2**n}-to-1 selector has no enable input. How many binary select wires does it need?',
          's independent bits name 2ˢ alternatives. Find the smallest exponent covering the data inputs.',
          n,f'2^{n} = {2**n}. Each combination picks one input.',
          (n-1,'This addresses only half the inputs.'),(n+1,'This gives twice as many codes as necessary.'),
          (2**n,'These are the data inputs, not the binary address width.'))
        q('2.3','counter',f'How many distinct states can a full {n}-bit binary counter visit before repeating?',
          'Independent flip-flops each store two possibilities. Multiply the possibilities, including zero.',
          2**n,f'Count from 0 to {2**n-1} inclusive. That is 2^{n} states.',
          (2**n-1,'This is the largest state label, excluding zero from the count.'),(n,'That is the number of storage bits. Each stores two possible values.'),
          (2**(n-1),'That count would use one fewer bit.'))
        q('2.4','asm',f'What decimal value is in A after this 8085 fragment for B = {n}?',
          'H suffixes mark hexadecimal literals. ADD B updates A and DCR subtracts one.',
          15+n,f'10H means decimal 16. Add {n}, then subtract 1 to reach {15+n}.',
          (16+n,'The last decrement has been skipped.'),(9+n,'10H is sixteen in decimal, not ten.'),
          (17+n,'DCR decrements rather than increments the accumulator.'),
          fig=f'MVI A,10H\nMVI B,{n:02X}H\nADD B\nDCR A',kind='Code')
        q('3.1','loop',f'What does this C loop print for an inclusive upper bound of {n}?',
          'Trace initialization, test, body, update. The sum from 1 through n is n(n+1)/2.',
          n*(n+1)//2,f'The body runs for 1 through {n}, so the sum is {n} × {n+1} / 2.',
          (n*(n-1)//2,'Stopping at n−1 would require a strict less-than comparison.'),
          (n*(n+1),'This omits the division by two in the arithmetic-series formula.'),
          (n*n,'This adds the final value every time, instead of increasing i.'),
          fig=f'int s = 0;\nfor (int i=1; i<={n}; ++i)\n  s += i;\nprintf("%d", s);',kind='Code')
        q('3.2','pointer',f'What is printed after changing this array through p when its middle value starts at {n}?',
          'The pointer is into the original array. p[1] denotes the element one place beyond *p.',
          n+12,f'p points to a[1]. p[1] is a[2], so add 12 to {n} and store the result in a[1].',
          (n,'This assumes the assignment changes a copy of the array.'),
          (12,'That is the element read on the right side, not the modified value.'),
          (n+2,'The first array element is before p, not one element after it.'),
          fig=f'int a[] = {{2, {n}, 12}};\nint *p = a + 1;\n*p += p[1];\nprintf("%d", a[1]);',kind='Code')
        q('4.1','pipe',f'An ideal {n}-stage pipeline runs 20 instructions with no stalls. Cycles from empty to completion?',
          'Count full latency once, then one cycle per remaining instruction in a single-issue ideal pipeline.',
          n+19,f'The first instruction finishes in {n} cycles. The other 19 need one more each.',
          (20,'This ignores pipeline filling.'),(n*20,'This assumes no overlap.'),
          (n+20,'The first completion was already counted in the fill cycles.'))
        q('4.2','cache',f'Cache hit time is 2 ns, miss rate {n}%, and additional miss penalty 100 ns. Average access time in ns?',
          'AMAT = hit time + miss probability × additional miss penalty.',
          2+n,f'Every access costs 2 ns. The average extra cost is {n}/100 × 100 = {n} ns.',
          (n,'This includes only the expected penalty.'),(102,'Only a miss incurs the full penalty.'),
          (102-n,'The penalty is weighted by misses, not hits.'))
        q('4.5','cpu',f'A task uses {n} ms per 20 ms period. What percent of a single CPU does it require on average?',
          'Utilization is execution time divided by period. Add the fractions for independent periodic work.',
          n*5,f'{n}/20 × 100 = {n*5}%. This average alone is not a general deadline guarantee.',
          (n/20,'This gives a fraction before conversion to percent.'),
          (n,'This is a duration in milliseconds.'),(n*10,'This assumes a 10 ms period.'))
        q('5.3','prefix',f'How many ordinary usable host addresses are in IPv4 192.168.0.0/{32-n} with network and broadcast reserved?',
          'IPv4 uses 32 bits. For this conventional subnet subtract two addresses from the block size.',
          2**n-2,f'{n} host bits give {2**n} addresses. Reserve all-zero and all-one host fields.',
          (2**n,'The block size counts both reserved addresses.'),(2**n-1,'This removes just one reserved address.'),
          (2**(n-1)-2,'That would use a prefix one bit longer.'))
        q('5.4','window',f'A TCP sender has cwnd {n*2} KiB and advertised window {n*3} KiB. With {n} KiB outstanding, how many more KiB can it send now, ignoring other limits?',
          'Compute the smaller of congestion and flow-control windows, then subtract data still in flight.',
          n,f'min({2*n}, {3*n}) − {n} = {n} KiB. Both limits must be respected.',
          (n*2,'This is the total permitted flight size before accounting for outstanding bytes.'),
          (n*3,'The advertised receive limit is larger than cwnd.'),(n*4,'Windows impose simultaneous limits and cannot be added.'))
        q('6.4','pixels',f'How many MiB for one uncompressed 1024 × {128*n} frame at 32 bits per pixel without padding?',
          'Multiply width by height and bytes per pixel, then divide by 1,048,576 for MiB.',
          n/2,f'32 bits = 4 bytes. 1024 × {128*n} × 4 / 1,048,576 = {n/2} MiB.',
          (n*4,'The bit count still needs division by eight.'),(n,'That would store two frames.'),
          (n/4,'This assumes 16-bit colour instead of 32-bit.'))
        q('6.5','order',f'Translate ({n}, 1) by (2, 0) and then scale by 3 about the origin. Final x coordinate?',
          'In a composition apply the first transformation to the point before operating on the result.',
          3*n+6,f'x becomes {n+2} after translation. Multiplying that entire coordinate by 3 gives {3*n+6}.',
          (3*n+2,'This performs scaling before translation.'),(3*n,'This omits the translation.'),
          (n+2,'This stops before scaling.'))
        q('6.6','depth',f'A pinhole camera looks along +z with focal length 4. For point ({n*3}, 2, 6), what is image x on z = 4?',
          'Use similar triangles, x′/f = x/z, on a virtual plane in front of the eye.',
          n*2,f'x′ = 4 × {3*n}/6 = {2*n}. The projected coordinate shrinks because z exceeds f.',
          (3*n,'Orthographic projection would ignore depth.'),(4.5*n,'This inverts the depth ratio.'),
          (12*n,'You multiplied by focal length but did not divide by depth.'))
        q('7.1','postfix',f'Evaluate this postfix expression with x = {n}.',
          'Push each number. For a binary operator, pop the right operand first and then the left.',
          (n+2)*4,f'First add {n} and 2 to obtain {n+2}. The final multiplication applies to that whole sum.',
          (n+8,'This treats the tokens as infix x + 2 × 4.'),(4*n+2,'You multiplied x alone by four before adding two.'),
          (n+2,'One more operator remains on the input.'),
          fig=f'{n}   2   +   4   *',kind='Diagram')
        q('7.2','path',f'For the undirected graph with AB weight {n}, what is the shortest distance from A to C?',
          'Add weights along each path and compare total costs instead of counting hops.',
          n+2,f'Via B costs {n} + 2 = {n+2}. The direct edge costs {n+5}, which is three more.',
          (n+5,'A single edge has fewer hops but higher cost here.'),(n,'This is the cost to B only.'),
          (2*n+7,'That sums every edge and includes a cycle.'),
          fig=f'       B\n   {n} /   \\ 2\n    A─────C\n       {n+5}',kind='Diagram')
        q('7.3','sql',f'Table T has {n} rows with score 5 and two rows with NULL. What single value does this SQL expression return?',
          'COUNT(column) ignores NULL values while COUNT(*) counts rows. DISTINCT would remove repeated values.',
          n,f'All {n} non-null values count separately, even though they are identical.',
          (n+2,'COUNT(*) would include the two NULL rows.'),(1,'COUNT(DISTINCT score) would count the value 5 once.'),
          (n*5,'SUM(score) adds the values instead of counting occurrences.'),
          fig='SELECT COUNT(score) FROM T;',kind='Code')
        q('7.5','wait',f'These jobs arrive at time 0 and run in FCFS order P, Q, R. How many ms does R wait when P needs {n} ms?',
          'Queue waiting excludes the job’s own CPU burst. Draw finish times from left to right.',
          n+2,f'P finishes at {n} and Q at {n+2}. R starts then and arrived at zero.',
          (n+6,'That includes R’s own four milliseconds and gives turnaround.'),
          (n,'Q must also finish first.'),(2,'This ignores the first job ahead of Q.'),
          fig=f'P [{n} ms] → Q [2 ms] → R [4 ms]',kind='Diagram')
        q('7.6','address',f'A byte-addressed system uses 4 KiB pages. What is the page number of virtual address {4096*n+37} with numbering from zero?',
          'Divide a virtual address by the page size. The integer quotient selects the page and remainder selects a byte.',
          n,f'{4096*n+37} = {n} × 4096 + 37, so page {n} and offset 37.',
          (37,'The remainder is the offset inside a page.'),(n+1,'Page indices start at zero, not one.'),
          (12,'Twelve is the number of bits needed for the offset.'))
        q('8.3','effort',f'A project needs {6*n} person-months over six months. Find average staff assuming smooth allocation.',
          'Effort = average people × duration. This accounting identity does not imply perfect parallel speedup.',
          n,f'Divide {6*n} person-months by 6 months to obtain {n} people on average.',
          (n*6,'This confuses total effort with average headcount.'),(36*n,'Multiplying by time gives incompatible units.'),
          (n*2,'That many people would account for the effort in three months under ideal allocation.'))
        q('9.2','astar',f'A* has two frontier nodes. Which f score is selected next when g(A) = {n}?',
          'For each node add the path cost and estimated remaining cost, then take the minimum.',
          n+2,f'A has f = {n} + 2 = {n+2}. B has f = {n+4} + 1 = {n+5}. A is selected.',
          (n+5,'B has the smaller heuristic alone but a greater total cost estimate.'),
          (n,'The path cost of A excludes its estimated remaining distance.'),(1,'Greedy best-first considers h alone.'),
          fig=f'Node    g     h\n A     {n:2}     2\n B     {n+4:2}     1',kind='Diagram')
        q('9.3','bayes',f'Among 100 items, {n} are defective. A detector flags all defective items and exactly {n*3} good items. What percent of flagged items are defective?',
          'Conditional probability changes the denominator to the group that satisfies the evidence.',
          25,f'{n} true flags out of {4*n} total gives {n}/{4*n} = 1/4. Convert to 25%.',
          (100,'All defective items are flagged. That is the reverse conditional.'),
          (75,'This is the share of false alarms among flags.'),(n,'This is the prior share among all items.'))
        q('9.6','activation',f'For x₁ = {n} and x₂ = 2, evaluate the indicated neuron’s output.',
          'Form the weighted sum, add the bias once, then apply max(0,z).',
          3*n-3,f'z = 3 × {n} − 2 − 1 = {3*n-3}. It is positive, so ReLU keeps it.',
          (3*n-2,'This omits the negative bias.'),(3*n+1,'This changes the second weight to positive one.'),
          (0,'ReLU zeros only the negative part. The net input here is positive.'),
          fig='x₁ ──(×3)──┐\n           Σ ── ReLU\nx₂ ──(×−1)─┘\n        bias −1',kind='Diagram')
        q('10.1','scale',f'A {n} cm segment on a drawing at 1:200 represents how many metres?',
          'A scale of 1:k means one drawing unit represents k actual units. Convert units only after scaling.',
          2*n,f'{n} × 200 = {200*n} cm. Divide by 100 cm per metre to get {2*n} m.',
          (200*n,'That is the real length in centimetres.'),(n/2,'This reverses the scale after unit conversion.'),
          (20*n,'There are 100 centimetres per metre, not ten.'))
        q('10.2','npv',f'Invest Rs {100*n} now and receive Rs {110*(n+1)} after one year at a 10% discount rate. NPV in rupees?',
          'Discount the future inflow by dividing by 1 + i and subtract the initial outflow at time zero.',
          100,f'Present inflow = {110*(n+1)}/1.10 = {100*(n+1)}. Net = {100*(n+1)} − {100*n} = 100.',
          (100*(n+1),'This is the gross present inflow before investment cost.'),
          (110+10*n,'This subtracts cash amounts at different dates without discounting.'),
          (-100,'The signs of inflow and outflow were reversed.'))
        q('10.3','pert',f'Activity estimates in days are optimistic {n}, most likely {n+1}, pessimistic {n+8}. Classic PERT expected time?',
          'Use (a + 4m + b)/6. Give the most likely outcome four times the weight of either extreme.',
          n+2,f'({n} + 4 × {n+1} + {n+8}) / 6 = {6*n+12}/6 = {n+2} days.',
          (n+3,'This is an unweighted average of three estimates.'),(n+4,'This averages just the extremes.'),
          (n+1,'This is the mode alone. The long pessimistic tail shifts the estimate.'))
        q('10.3','cpm',f'Two independent activities start together. C needs both. What is the earliest project finish in days for A = {n}?',
          'At a merge take the maximum predecessor finish. Sequential durations on the same path add.',
          n+5,f'B finishes later at day {n+2}. Add C’s three days to get {n+5}.',
          (2*n+5,'This serializes two independent activities.'),(n+3,'This ignores the slower predecessor.'),
          (n+2,'C still has to run after the merge.'),
          fig=f'       A ({n}) ───┐\nStart           ├─ C (3) ─ End\n       B ({n+2}) ───┘',kind='Diagram')
        q('10.4','risk',f'A risk has probability {n*5}% and one possible loss of Rs 2,000 if it occurs. What is the expected loss in rupees?',
          'Multiply the conditional impact by its probability. A percentage needs division by 100.',
          n*100,f'{5*n}/100 × 2,000 = {100*n}. Zero loss in the other outcome contributes nothing.',
          (2000,'This assumes the event is certain.'),(10000*n,'This treats the percentage as a whole multiplier.'),
          (n*5,'This is a probability percentage, not an amount of money.'))
