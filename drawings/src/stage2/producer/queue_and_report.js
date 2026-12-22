// size: 2000x950
// out: images/stage2/producer/queue_and_report.png
// Reader gets: produce() only fills a queue in the program; a thread sends it later and the broker's answer comes back as a delivery report.
rect(50, 130, 1180, 560);
text('your Python program', 640, 200, 48);
lines(['produce(...)', 'produce(...)', 'produce(...)'], 100, 340, 42, 110);
highlight(560, 300, 420, 290);
rect(550, 290, 440, 310);
text('queue in memory', 770, 265, 44);
[1105, 1106, 1107].forEach((id, i) => {
  rect(600, 320 + i * 90, 340, 70);
  text('booking ' + id, 770, 368 + i * 90, 38);
  arrow([[380, 325 + i * 110], [480, 340 + i * 95], [590, 355 + i * 90]], {});
});
rect(1600, 290, 340, 310);
text('broker', 1770, 430, 54);
text('demo-send', 1770, 500, 40, 'middle', GREY);
arrow([[1000, 410], [1290, 380], [1590, 410]], {});
text('background thread', 1410, 300, 40);
text('sends one batch', 1410, 350, 40);
arrow([[1700, 610], [1500, 800], [900, 830], [300, 780], [230, 700]], { stroke: BLUE, strokeLineDash: [18, 14] });
text('delivery report: ok / refused', 960, 770, 44, 'middle', BLUE);
text('arrives during poll() or flush()', 960, 900, 38, 'middle', GREY);
signature();
