package com.ammar.aisingestservice.runner;

import com.ammar.aisingestservice.config.AppProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.opencsv.CSVReader;
import dk.tbsalling.aismessages.AISInputStreamReader;
import dk.tbsalling.aismessages.ais.messages.AISMessage;
import dk.tbsalling.aismessages.ais.messages.PositionReport;
import dk.tbsalling.aismessages.ais.messages.ShipAndVoyageData;
import dk.tbsalling.aismessages.ais.messages.StaticDataReport;
import dk.tbsalling.aismessages.ais.messages.types.AISMessageType;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@Component
@RequiredArgsConstructor
public class CsvToKafkaRunner implements CommandLineRunner {

    private final AppProperties props;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper;

    @Override
    public void run(String... args) throws Exception {
        Path csvPath = Path.of(props.getCsv().getPath()).toAbsolutePath().normalize();
        System.out.println("Reading CSV: " + csvPath);

        String positionTopic = props.getKafka().getTopics().getPosition();
        String staticTopic = props.getKafka().getTopics().getStaticTopic();

        System.out.println("Kafka position topic: " + positionTopic);
        System.out.println("Kafka static topic:   " + staticTopic);

        try (
                PipedOutputStream pos = new PipedOutputStream();
                PipedInputStream pis = new PipedInputStream(pos, 64 * 1024)
        ) {
            AtomicLong decodedCount = new AtomicLong(0);
            AtomicLong sentCount = new AtomicLong(0);
            AtomicLong posCount = new AtomicLong(0);
            AtomicLong staticCount = new AtomicLong(0);

            AISInputStreamReader streamReader = new AISInputStreamReader(
                    pis,
                    (AISMessage msg) -> {
                        decodedCount.incrementAndGet();
                        try {
                            Map<String, Object> outEvent = toFilteredEvent(msg);
                            if (outEvent == null) return;

                            String kind = (String) outEvent.get("kind");
                            String topic = "position".equals(kind) ? positionTopic : staticTopic;

                            String key = String.valueOf(outEvent.get("mmsi"));
                            String json = mapper.writeValueAsString(outEvent);
                            kafkaTemplate.send(topic, key, json);

                            sentCount.incrementAndGet();
                            if ("position".equals(kind)) posCount.incrementAndGet();
                            else staticCount.incrementAndGet();

                            long d = decodedCount.get();
                            if (d % 2000 == 0) {
                                System.out.printf("Decoded=%d Sent=%d position=%d static=%d%n",
                                        d, sentCount.get(), posCount.get(), staticCount.get());
                            }
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    }
            );

            Thread decoderThread = new Thread(streamReader::run, "ais-decoder");
            decoderThread.start();

            long fed = feedCsvIntoPipe(csvPath, pos);
            pos.close();

            decoderThread.join();
            kafkaTemplate.flush();
        }

        System.exit(0);
    }

    private Map<String, Object> toFilteredEvent(AISMessage msg) {
        AISMessageType mt = msg.getMessageType();

        String ts = (msg.getMetadata() != null && msg.getMetadata().received() != null)
                ? msg.getMetadata().received().toString()
                : Instant.now().toString();

        if (isPositionType(mt)) {
            if (!(msg instanceof PositionReport pr)) return null;

            Double lat = (double) pr.getLatitude();
            Double lon = (double) pr.getLongitude();
            if (lat == null || lon == null) return null;
            if (lat < -90 || lat > 90 || lon < -180 || lon > 180) return null;

            Map<String, Object> e = new LinkedHashMap<>();
            e.put("kind", "position");
            e.put("ts", ts);
            e.put("mmsi", msg.getSourceMmsi().getMmsi());
            e.put("msgType", mt.getCode());
            e.put("lat", lat);
            e.put("lon", lon);
            e.put("sog", pr.getSpeedOverGround());
            e.put("cog", pr.getCourseOverGround());
            e.put("heading", pr.getTrueHeading());
            e.put("navStatus", pr.getNavigationStatus() != null ? pr.getNavigationStatus().name() : null);

            return e;
        }

        if (isStaticType(mt)) {
            if (mt.getCode() == 5 && msg instanceof ShipAndVoyageData s) {
                Map<String, Object> e = new LinkedHashMap<>();
                e.put("kind", "static");
                e.put("ts", ts);
                e.put("mmsi", msg.getSourceMmsi().getMmsi());
                e.put("msgType", 5);
                e.put("shipName", safeTrim(s.getShipName()));
                e.put("callsign", safeTrim(s.getCallsign()));
                e.put("imo", s.getImo() != null ? s.getImo().getImo() : null);
                e.put("shipType", s.getShipType() != null ? s.getShipType().name() : null);
                e.put("toBow", s.getToBow());
                e.put("toStern", s.getToStern());
                e.put("toPort", s.getToPort());
                e.put("toStarboard", s.getToStarboard());

                return e;
            }

            if (mt.getCode() == 24 && msg instanceof StaticDataReport s) {
                Map<String, Object> e = new LinkedHashMap<>();
                e.put("kind", "static");
                e.put("ts", ts);
                e.put("mmsi", msg.getSourceMmsi().getMmsi());
                e.put("msgType", 24);
                e.put("shipName", safeTrim(s.getShipName()));
                e.put("callsign", safeTrim(s.getCallsign()));
                e.put("shipType", s.getShipType() != null ? s.getShipType().name() : null);
                e.put("toBow", s.getToBow());
                e.put("toStern", s.getToStern());
                e.put("toPort", s.getToPort());
                e.put("toStarboard", s.getToStarboard());

                return e;
            }

            return null;
        }

        return null;
    }

    private boolean isPositionType(AISMessageType mt) {
        int code = mt.getCode();
        return code == 1 || code == 2 || code == 3 || code == 18 || code == 19 || code == 27;
    }

    private boolean isStaticType(AISMessageType mt) {
        int code = mt.getCode();
        return code == 5 || code == 24;
    }

    private String safeTrim(String s) {
        if (s == null) return null;
        s = s.trim();
        return s.isEmpty() ? null : s;
    }

    private long feedCsvIntoPipe(Path csvPath, OutputStream out) throws Exception {
        try (
                CSVReader reader = new CSVReader(new BufferedReader(
                        new InputStreamReader(Files.newInputStream(csvPath), StandardCharsets.UTF_8)
                ))
        ) {
            int nmeaIdx = 0;

            if (props.getCsv().isHasHeader()) {
                String[] header = reader.readNext();
                if (header == null) throw new IllegalStateException("CSV is empty");
                nmeaIdx = findColumnIndex(header, props.getCsv().getNmeaColumn());
            }

            long delayMs = props.getThrottle().getDelayMs();
            String[] row;
            long count = 0;

            while ((row = reader.readNext()) != null) {
                if (row.length <= nmeaIdx) continue;

                String raw = row[nmeaIdx];
                String sentence = normalizeToNmeaSentence(raw);
                if (sentence == null) continue;

                out.write(sentence.getBytes(StandardCharsets.UTF_8));
                out.write('\n');
                out.flush();

                count++;
                if (delayMs > 0) TimeUnit.MILLISECONDS.sleep(delayMs);

                if (count % 1000 == 0) {
                    System.out.println("Fed " + count + " AIS NMEA sentences...");
                }
            }

            return count;
        }
    }

    private String normalizeToNmeaSentence(String s) {
        if (s == null) return null;
        s = s.trim();
        if (s.isEmpty()) return null;

        int idx = s.indexOf("!AIVDM");
        if (idx < 0) idx = s.indexOf("!AIVDO");
        if (idx < 0) return null;

        String sentence = s.substring(idx).trim();
        if (!(sentence.startsWith("!AIVDM") || sentence.startsWith("!AIVDO"))) return null;

        return sentence;
    }

    private int findColumnIndex(String[] header, String colName) {
        for (int i = 0; i < header.length; i++) {
            if (colName.equalsIgnoreCase(header[i].trim())) return i;
        }
        throw new IllegalArgumentException(
                "Column '" + colName + "' not found. Header: " + String.join(",", header)
        );
    }
}
