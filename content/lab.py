"""Independent calculation methods with explicit error models and integer inputs."""


def problems(add):
    def problem(section, name, question, hint, answer, steps, *traps, figure='', kind='Numerical'):
        add(section, section+'-'+name,kind,question,figure,hint,[(answer,steps),*traps])

    for i in range(12):
        n=4+i
        a=3+i%4
        b=5+2*(i//4)
        r=a+b
        problem('1.1','delta',f'A balanced delta has {3*n} Ω on every side. What resistance in Ω is measured between any two terminals with the third left open?',
                'The direct path is in parallel with the two remaining sides in series. An open external terminal does not break their internal connection.',
                2*n,f'One path has {3*n} Ω and the other {6*n} Ω. R = ({3*n} × {6*n})/({9*n}) = {2*n} Ω.',
                (n,'This is one equivalent star arm. Two arms connect the measuring points.'),
                (3*n,'The long route still carries current even with no external load at the third corner.'),
                (9*n,'The three resistors are not a single series path between these points.'))
        problem('1.2','phasor',f'A series RL load has R = {3*n} Ω, XL = {4*n} Ω and RMS voltage {10*n} V. Find average power in watts.',
                'Resistance and reactance are perpendicular components. Use the impedance magnitude for current, then only R for heat.',
                12*n,f'|Z| = √({3*n}² + {4*n}²) = {5*n} Ω. Current is 2 A. P = 2² × {3*n} = {12*n} W.',
                (20*n,'VI gives apparent power in VA. Multiply by R/|Z| to obtain watts.'),
                (16*n,'I²XL is reactive power in var.'),
                (6*n,'IR is voltage drop across the resistor. Power needs a second factor of current.'))
        problem('1.3','alternator',f'A synchronous alternator has {2*a} poles and runs at {600*b} rpm. What is the electrical frequency in Hz?',
                'Each mechanical turn carries one electrical cycle per pair of poles. Convert rpm to revolutions per second.',
                a*10*b,f'{2*a}/2 = {a} pole pairs. {600*b}/60 = {10*b} revolutions/s. Multiply to obtain {a*10*b} Hz.',
                (2*a*10*b,'A pair of poles gives one cycle. This counts both poles separately.'),
                (10*b,'This is mechanical frequency. The rotor has more than one pole pair.'),
                (600*b*a,'This gives cycles per minute, before conversion to seconds.'))
        problem('1.6','powerdb',f'Power enters an amplifier at 2 mW and exits at {2*10**(i%3+1)} mW. A following stage adds {n} dB. Total power gain in dB?',
                'Convert each power ratio using 10 log₁₀(Pout/Pin). Cascaded gains then add in dB.',
                (i%3+1)*10+n,f'The first ratio is 10^{i%3+1}, hence {(i%3+1)*10} dB. Add {n} dB for the next stage.',
                ((i%3+1)*20+n,'The factor 20 applies to an amplitude ratio with appropriate equal impedances.'),
                ((i%3+1)*10,'This includes just the first stage.'),
                (0,'Both stages amplify so the total logarithmic gain is positive.'))
        bits=5+i
        problem('2.1','signed',f'A {bits}-bit two’s complement temperature reading has its high bit set and all lower bits clear. What decimal value does it represent?',
                'In two’s complement the top bit has negative positional weight. Lower bits retain positive weights.',
                -(2**(bits-1)),f'The high bit weighs −2^{bits-1}. With no positive bits set the value is −{2**(bits-1)}.',
                (2**(bits-1),'This interprets the high bit as unsigned.'),
                (-(2**(bits-1))+1,'The negative range extends one value further than the positive range.'),
                (0,'A sign-magnitude representation might encode negative zero. Two’s complement has only one zero.'))
        problem('2.3','divisor',f'A {n}-stage ripple counter of toggle flip-flops receives a {2**n*a} kHz clock. What is the last stage’s frequency in kHz?',
                'Each stage toggles on an active edge and takes two input cycles to complete one output cycle.',
                a,f'The total divisor is 2^{n} = {2**n}. Divide {2**n*a} by {2**n} for {a} kHz.',
                (2*a,'This is the penultimate output.'),
                (a/2,'One extra flip-flop would produce this frequency.'),
                (2**n,'This is the divisor, not the resulting frequency.'))
        problem('2.5','serial',f'A UART uses one start bit, eight data bits, one parity bit and two stop bits per byte. How many complete payload bytes/s fit at {1200*n} bit/s with continuous transmission?',
                'Count the entire serial frame. Payload bytes consume more than eight transmitted bits when overhead is present.',
                n*100,f'Frame length = 1 + 8 + 1 + 2 = 12 bits. {1200*n}/12 = {100*n} payload bytes/s.',
                (n*150,'Dividing by eight ignores every framing bit.'),
                (n*120,'Ten-bit framing would omit parity and one stop bit.'),
                (n*800,'This is payload bits per second. Each byte holds eight of them.'))
        problem('3.1','matrix',f'What is printed when the first initializer is {n}? Assume a hosted C implementation with stdio.h.',
                'Use the array shape to select the row and column. Arithmetic on int values here uses integer division.',
                (n+b)//2,f'The chosen values are {n} and {b}. Their sum is {n+b}. Divide by 2 and discard any fractional part.',
                (n+b,'The expression divides the sum before printing.'),
                (n+b*2,'The parentheses put both entries inside the division. No multiplication occurs.'),
                (n+b+1,'Array indices begin at zero. They do not add one to the values.'),
                figure=f'int m[2][2] = {{{{{n}, {a}}},\n               {{1, {b}}}}};\nprintf("%d", (m[0][0]+m[1][1])/2);',kind='Code')
        problem('3.2','stride',f'For n = {n}, what value is printed? The array is fully allocated and ptrdiff_t uses the usual %td format.',
                'Subtracting two pointers within the same array gives an element distance. Do not convert it to a byte count.',
                n,f'The indices differ by {n+2} − 2 = {n}. The element size cancels out.',
                (n+2,'This ignores the starting offset of p.'),
                (4*n,'That would be a byte distance on an implementation with four-byte int.'),
                (n+1,'The number of elements counting both endpoints includes one more than the distance.'),
                figure=f'int arr[32];\nint *p = arr + 2;\nint *q = arr + {n+2};\nprintf("%td", q-p);',kind='Code')
        problem('3.6','generic',f'What is printed when the first argument is {n}? Assume ordinary C++17 and the standard iostream header.',
                'Follow the explicit type argument. For integer operands the quotient drops its fractional part before it reaches the caller.',
                n,f'Both values convert to int. {2*n+1}/2 as integer division gives {n}, leaving a remainder of 1.',
                (n+.5,'This would require a floating-point division.'),
                (n+1,'The quotient truncates toward zero rather than rounding to the nearest integer.'),
                (1,'This is the remainder, obtainable with the percent operator.'),
                figure=f'template<class T>\nT half(T x) {{ return x / 2; }}\n// in main\nstd::cout << half<int>({2*n+1});',kind='Code')
        problem('4.1','runtime',f'A program executes {n} million instructions at CPI {a} on a 2 GHz CPU. CPU time in ms?',
                'Multiply instructions by cycles per instruction. Divide the resulting cycle count by cycles per second, then convert to milliseconds.',
                a*n/2,f'{n} × {a} = {a*n} million cycles. A 2 GHz clock provides 2 million cycles/ms, so use {a*n}/2.',
                (a*n,'This is the number of millions of cycles, before dividing by clock rate.'),
                (n/2,'This assumes one cycle per instruction.'),
                (a*n*2,'A higher clock rate reduces execution time, so divide rather than multiply.'))
        size=2**(n+6)
        problem('4.2','mapping',f'A direct-mapped cache contains {size} bytes of data with blocks of {2**a} bytes. How many index bits select a line?',
                'Divide data capacity by block size, then take log₂ of the line count.',
                n+6-a,f'Capacity = 2^{n+6} bytes. Divide by 2^{a} for 2^{n+6-a} lines, requiring {n+6-a} bits.',
                (n+6,'This addresses individual bytes, including the offset.'),
                (n+6-a+1,'One extra index bit would select twice as many lines.'),
                (2**(n+6-a),'This counts lines rather than bits in their address.'))
        problem('5.3','subnetcount',f'How many equal /{16+n} IPv4 subnets fit inside one /16 allocation, including the first and last subnets?',
                'The increase in prefix length counts new subnet bits. Host reservations inside a subnet do not reduce the number of subnets.',
                2**n,f'{16+n} − 16 = {n} borrowed bits gives 2^{n} distinct prefixes.',
                (2**n-2,'Network and broadcast reservations concern conventional host addresses, not the number of prefixes.'),
                (n,'This is the number of borrowed bits. Each bit doubles the count.'),
                (2**(n-1),'This borrows one fewer bit than the stated prefix change.'))
        problem('5.4','bdp',f'An ideal link carries {8*n} Mbit/s with 40 ms round-trip time. Minimum outstanding data to fill the link, in decimal kB? Ignore headers and loss.',
                'The bandwidth-delay product is rate times round-trip time. Convert bits to bytes and use 1000 bytes per decimal kB.',
                40*n,f'{8*n} million × 0.04 = {320*n} thousand bits. Divide by 8 for {40*n} kB.',
                (320*n,'This is kilobits, not kilobytes.'),
                (20*n,'Half the given round trip ignores the return path for acknowledgements.'),
                (40*n*1000,'This is a count of individual bytes.'))
        problem('6.1','subset',f'An NFA has {n} states. In subset construction, how many different subsets are theoretically possible before removing unreachable states?',
                'A deterministic state is a set of NFA states. Each NFA state can independently be present or absent.',
                2**n,f'{n} yes/no decisions yield 2^{n} combinations. Include the empty set even if it will be unreachable.',
                (2**n-1,'This omits the empty subset.'),
                (n,'One deterministic state can represent several simultaneous possibilities.'),
                (2*n,'The independent choices multiply rather than add.'))
        problem('6.5','window',f'World x spans [10, 30]. Viewport x spans [100, 500]. Where does world x = {10+n} map?',
                'Subtract the window origin. Scale by viewport width divided by window width. Finally add the viewport origin.',
                100+20*n,f'The horizontal fraction is {n}/20. Multiply by 400 and add 100 to obtain {100+20*n}.',
                (20*n,'This is the offset from the viewport origin.'),
                (100+20*(10+n),'This forgets the nonzero world origin.'),
                (100+n,'The offset was translated without the 20-fold scale change.'))
        problem('7.1','height',f'A perfect binary tree has {2**n-1} vertices. If the root is at level zero, what is its height in edges?',
                'A perfect binary tree contains 1 + 2 + … + 2ʰ = 2^(h+1) − 1 nodes.',
                n-1,f'Add one to get {2**n} = 2^{n}. Then h+1 = {n}, so h = {n-1}.',
                (n,'This counts levels including the root rather than edges.'),
                (2**(n-1),'This counts leaves on the last level.'),
                (2**n-2,'This would be the height of a single chain.'))
        problem('7.2','edges',f'How many edges does a complete simple undirected graph on {n} vertices contain?',
                'Each vertex has n−1 neighbours. The degree sum counts every undirected edge at both ends.',
                n*(n-1)//2,f'{n} × {n-1} / 2 = {n*(n-1)//2}. Loops are excluded.',
                (n*(n-1),'This double counts the two endpoint orders.'),
                (n-1,'This is the edge count of a spanning tree.'),
                (n*(n+1)//2,'This includes an extra loop at every vertex.'))
        problem('7.3','join',f'Orders has {n} rows for customer X and two for Y. Offers has three rows for X and none for Y. How many rows does the query return before aggregation?',
                'An equality join returns all matching pairs. Multiply each left multiplicity by its matching right multiplicity, then sum over keys.',
                n*3,f'X contributes {n} × 3 pairs. Y contributes 2 × 0. There is no DISTINCT.',
                (n,'This counts only the matching left rows without repeating them.'),
                (n*3+2,'This would be the left outer join retaining Y.'),
                ((n+2)*3,'This is the Cartesian product without the equality filter.'),
                figure='SELECT o.*, p.*\nFROM Orders o JOIN Offers p\n  ON o.customer = p.customer',kind='Code')
        problem('7.6','blocks',f'A file has {n*4096+73} bytes. The filesystem allocates whole 4096-byte blocks with no compression or inline data. How many data blocks are needed?',
                'File allocation rounds up even for a partially filled final block. Metadata is outside the requested count.',
                n+1,f'There are {n} whole blocks plus 73 bytes. The tail needs another block.',
                (n,'This drops the partial final block.'),
                (73,'This counts bytes in the last block rather than the number of blocks.'),
                (4096-73,'This is the internal waste of the final block in bytes.'))
        problem('8.3','cyclomatic',f'A connected control-flow graph has {2*n+1} nodes and {3*n} edges, with one entry and one exit. Find McCabe cyclomatic complexity.',
                'For one connected flow graph with a single exit, use E − N + 2. This measures independent control paths, not every possible loop count.',
                n+1,f'{3*n} − {2*n+1} + 2 = {n+1}.',
                (n-1,'This omits the correction for a connected control-flow graph.'),
                (n,'This adds only one to E − N.'),
                (3*n,'Counting edges alone ignores the graph structure.'))
        problem('9.5','fuzzy',f'Two rules fire to degrees {n}/20 and {n+3}/20. Using the minimum t-norm for AND and maximum for OR, what is the ordered pair (AND, OR)?',
                'Fuzzy membership measures degree rather than a probability distribution. Apply the specified operators directly.',
                f'({n}/20, {n+3}/20)',f'The smaller membership {n}/20 gives the conjunction and the larger {n+3}/20 gives the disjunction.',
                (f'({n+3}/20, {n}/20)','This reverses the minimum and maximum.'),
                ('(0, 1)','These are Boolean extremes. Neither degree is at an endpoint.'),
                (f'({n}/20, {n}/20)','This applies minimum to both connectives.'))
        problem('9.6','weights',f'A dense network has {n} inputs, 3 hidden units and 2 outputs with one bias per non-input unit. How many trainable parameters are there?',
                'Count each connection once between adjacent layers. Add one bias for each hidden and output neuron.',
                n*3+11,f'First layer has {n} × 3 + 3. Output layer has 3 × 2 + 2. Total = {n*3+11}.',
                (n*3+6,'Only connection weights are counted here.'),
                (n*3+3,'This omits the output layer.'),
                (n*3+11+n,'The input features do not each receive a trainable bias.'))
        problem('10.3','variance',f'PERT estimates in days are optimistic 2, most likely {2+2*n}, pessimistic {2+6*n}. What is the classic activity time variance in days squared?',
                'The traditional PERT approximation uses the range divided by six for standard deviation. Square it for variance.',
                n*n,f'The range is {6*n}. Divide by six for {n} days, then square for {n*n} days².',
                (n,'This is the standard deviation before squaring.'),
                (36*n*n,'This squares the full range without dividing by six first.'),
                (6*n*n,'The denominator six must also be squared.'))
