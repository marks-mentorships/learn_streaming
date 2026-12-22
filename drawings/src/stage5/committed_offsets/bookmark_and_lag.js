// size: 2000x900
// out: images/stage5/committed_offsets/bookmark_and_lag.png
// Reader gets: the committed offset is the next message to read, and lag is what lies between it and the end.
const X = 90, W1 = 130, Y = 340, H1 = 150;
highlight(X + 8 * W1 + 6, Y + 8, 5 * W1 - 12, H1 - 16);
text('one partition', X, 120, 46, 'start');
for (let i = 0; i < 13; i++) { rect(X + i * W1, Y, W1, H1); text(String(i), X + (i + 0.5) * W1, Y + 92, 48); }
// bookmark at 8
arrow([[X + 8.5 * W1, 190], [X + 8.5 * W1, 260], [X + 8.5 * W1, Y - 15]], { stroke: BLUE });
text('committed offset: 8', X + 8.5 * W1, 110, 46, 'middle', BLUE);
text('the next message to read', X + 8.5 * W1, 165, 40, 'middle', BLUE);
// high watermark after 12
line(X + 13 * W1, 285, X + 13 * W1, Y + H1 + 40);
text('high watermark: 13', 1940, 210, 44, 'end');
text('(the next new message)', 1940, 262, 38, 'end', GREY);
text('handled: 0 to 7', X + 4 * W1, 580, 44);
line(X + 8 * W1 + 10, 525, X + 13 * W1 - 10, 525);
line(X + 8 * W1 + 10, 505, X + 8 * W1 + 10, 525); line(X + 13 * W1 - 10, 505, X + 13 * W1 - 10, 525);
text('lag: 13 - 8 = 5', X + 10.5 * W1, 580, 46);
signature();
