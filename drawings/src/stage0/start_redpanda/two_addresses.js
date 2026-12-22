// size: 2000x1100
// out: images/stage0/start_redpanda/two_addresses.png
// Reader gets: the same broker has one address for your computer and another one inside the container.
rect(50, 50, 1900, 940);
text('your computer', 90, 120, 48, 'start');

frame(100, 330, 600, 330, 'terminal', 'second tab');
lines(['$ python my_producer.py'], 130, 490, 40);
text('a Kafka client', 400, 600, 38, 'middle', GREY);

rect(1080, 160, 800, 760);
text('container: streaming-redpanda', 1480, 230, 42);
rect(1260, 300, 440, 150);
text('rpk', 1480, 395, 52);
highlight(1215, 650, 540, 190);
rect(1200, 640, 560, 210);
text('the Redpanda broker', 1480, 760, 48);

arrow([[710, 560], [900, 700], [1190, 745]], { stroke: BLUE });
text('127.0.0.1:19092', 790, 800, 48, 'middle', BLUE);
arrow([[1480, 460], [1470, 540], [1480, 630]], {});
text('redpanda:9092', 1500, 560, 46, 'start');
signature();
