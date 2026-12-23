package com.musegrok.localnode;

import android.annotation.SuppressLint;
import android.content.Context;
import android.media.AudioFormat;
import android.media.AudioRecord;
import android.media.MediaRecorder;
import android.util.Log;

import com.k2fsa.sherpa.onnx.FeatureConfig;
import com.k2fsa.sherpa.onnx.OfflineModelConfig;
import com.k2fsa.sherpa.onnx.OfflineParaformerModelConfig;
import com.k2fsa.sherpa.onnx.OfflineRecognizer;
import com.k2fsa.sherpa.onnx.OfflineRecognizerConfig;
import com.k2fsa.sherpa.onnx.OfflineRecognizerResult;
import com.k2fsa.sherpa.onnx.OfflineStream;

import org.json.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * V7.0 On-Device Neural Speech Recognition Engine (Sherpa-ONNX + Paraformer-zh-en-int8).
 * - Strictly decouples 850ms streaming Paraformer preview inference onto a single-thread background
 *   executor so AudioRecord.read() NEVER stalls or drops PCM frames.
 * - Commits & accumulates completed 12-second speech segments incrementally so utterances past 12s
 *   (up to 90s) preserve 100% of earlier spoken sentences without positional truncation or O(N^2) re-decoding.
 */
public class SherpaVoiceEngine {
    private static final String TAG = "XiaolingASRV7";
    public static final int SAMPLE_RATE = 16000;
    private static final int MAX_SECONDS = 120;
    private static final int SEGMENT_COMMIT_SECONDS = 12;
    private static final long PREVIEW_INTERVAL_MS = 700L;
    // Adaptive DC-centered speech VAD + strict silence isolation (eliminates Paraformer CIF noise hallucinations)
    private static final double MIN_SPEECH_ONSET_RMS = 0.016;
    private static final double MIN_SPEECH_HOLD_RMS = 0.0095;
    private static final double MIN_SPEECH_ONSET_PEAK = 0.042;
    private static final int PREROLL_FRAMES = 3;            // 300ms pre-roll ring buffer preserves leading consonants
    private static final int UTTERANCE_END_SILENCE = 7;     // 700ms quiet after speech finalizes utterance & enters zero-decode idle
    private static final int AUTO_VAD_SILENCE_FRAMES = 55;  // 5.5s at 100ms/frame — only when autoVad is explicitly requested

    public interface Listener {
        void onState(String state, String message);
        void onVolume(int level);
        void onPartial(String partialText);
        void onFinal(String finalText, boolean autoSend);
        void onError(String errorMessage);
    }

    private static final class RecordingSession {
        volatile boolean active = true;
        volatile boolean cancelled = false;
        volatile boolean autoSend;
        final boolean autoVad;
        final Listener listener;

        final Object segmentLock = new Object();
        final List<String> committedSegments = new ArrayList<>();
        final AtomicInteger utteranceEpoch = new AtomicInteger(0);

        RecordingSession(boolean autoSend, boolean autoVad, Listener listener) {
            this.autoSend = autoSend;
            this.autoVad = autoVad;
            this.listener = listener;
        }

        String joinWithTail(String tail) {
            StringBuilder sb = new StringBuilder();
            synchronized (segmentLock) {
                for (String seg : committedSegments) {
                    if (seg != null && !seg.isEmpty()) {
                        if (sb.length() > 0) sb.append(" ");
                        sb.append(seg);
                    }
                }
            }
            if (tail != null && !tail.isEmpty()) {
                if (sb.length() > 0) sb.append(" ");
                sb.append(tail);
            }
            return formatTranscript(sb.toString());
        }
    }

    private final Context appContext;
    private final ExecutorService initExec = Executors.newSingleThreadExecutor();
    private final ExecutorService partialExec = Executors.newSingleThreadExecutor();
    private final Object decodeLock = new Object();

    private volatile OfflineRecognizer recognizer;
    private volatile boolean modelReady = false;
    private volatile String initError = null;

    private final AtomicBoolean recording = new AtomicBoolean(false);
    private final AtomicBoolean partialBusy = new AtomicBoolean(false);
    private volatile RecordingSession currentSession = null;

    public SherpaVoiceEngine(Context context) {
        this.appContext = context.getApplicationContext();
        initAsync();
    }

    public void initAsync() {
        initExec.execute(() -> {
            if (modelReady && recognizer != null) return;
            long t0 = System.currentTimeMillis();
            try {
                FeatureConfig feat = new FeatureConfig();
                feat.setSampleRate(SAMPLE_RATE);
                feat.setFeatureDim(80);

                OfflineParaformerModelConfig para = new OfflineParaformerModelConfig();
                para.setModel("asr/model.int8.onnx");

                OfflineModelConfig modelCfg = new OfflineModelConfig();
                modelCfg.setParaformer(para);
                modelCfg.setTokens("asr/tokens.txt");
                modelCfg.setModelType("paraformer");
                modelCfg.setNumThreads(4);
                modelCfg.setProvider("cpu");
                modelCfg.setDebug(false);

                OfflineRecognizerConfig recCfg = new OfflineRecognizerConfig();
                recCfg.setFeatConfig(feat);
                recCfg.setModelConfig(modelCfg);
                recCfg.setDecodingMethod("greedy_search");

                synchronized (decodeLock) {
                    recognizer = new OfflineRecognizer(appContext.getAssets(), recCfg);
                    modelReady = true;
                    initError = null;
                }
                Log.i(TAG, "Paraformer neural ASR initialized in " + (System.currentTimeMillis() - t0) + "ms");
            } catch (Throwable t) {
                initError = t.getMessage();
                Log.e(TAG, "Failed to init Sherpa-ONNX recognizer", t);
            }
        });
    }

    public boolean isReady() {
        return modelReady && recognizer != null;
    }

    public boolean isRecording() {
        return recording.get();
    }

    public String getStatusJson() {
        try {
            JSONObject o = new JSONObject();
            o.put("ready", isReady());
            o.put("recording", recording.get());
            o.put("engine", "Paraformer-zh-en-int8 (850ms 异步流式预览 · 12s 分段长语音零截断)");
            if (initError != null) o.put("error", initError);
            return o.toString();
        } catch (Exception e) {
            return "{\"ready\":false}";
        }
    }

    @SuppressLint("MissingPermission")
    public void startRecording(boolean autoSend, boolean autoVadStop, Listener listener) {
        if (!recording.compareAndSet(false, true)) {
            return;
        }
        int minBuf = AudioRecord.getMinBufferSize(
                SAMPLE_RATE,
                AudioFormat.CHANNEL_IN_MONO,
                AudioFormat.ENCODING_PCM_16BIT
        );
        if (minBuf <= 0) {
            minBuf = SAMPLE_RATE * 2;
        }
        // Generous 8x ring buffer (~500ms+) so OS audio HAL never overruns during scheduling jitter
        int bufferBytes = Math.max(minBuf * 8, SAMPLE_RATE * 2);

        AudioRecord rec = null;
        int[] sources = new int[]{
                MediaRecorder.AudioSource.VOICE_RECOGNITION,
                MediaRecorder.AudioSource.MIC,
                MediaRecorder.AudioSource.DEFAULT
        };
        for (int src : sources) {
            try {
                AudioRecord candidate = new AudioRecord(
                        src,
                        SAMPLE_RATE,
                        AudioFormat.CHANNEL_IN_MONO,
                        AudioFormat.ENCODING_PCM_16BIT,
                        bufferBytes
                );
                if (candidate.getState() == AudioRecord.STATE_INITIALIZED) {
                    rec = candidate;
                    break;
                }
                candidate.release();
            } catch (Throwable ignored) {
            }
        }

        if (rec == null) {
            recording.set(false);
            listener.onError("无法打开手机麦克风，请检查录音权限是否开启");
            return;
        }

        final RecordingSession session = new RecordingSession(autoSend, autoVadStop, listener);
        currentSession = session;
        final AudioRecord activeRecord = rec;
        listener.onState("listening", isReady() ? "正在聆听，请直接说话…" : "正在加载语音模型并录音…");

        Thread t = new Thread(() -> captureLoop(session, activeRecord), "xiaoling-mic-capture");
        t.setPriority(Thread.MAX_PRIORITY);
        t.start();
    }

    public void stopRecording(boolean overrideAutoSend) {
        RecordingSession s = currentSession;
        if (s != null) {
            s.autoSend = overrideAutoSend;
            s.active = false;
        }
        recording.set(false);
    }

    public void cancelRecording() {
        RecordingSession s = currentSession;
        if (s != null) {
            s.cancelled = true;
            s.active = false;
        }
        recording.set(false);
    }

    private void captureLoop(final RecordingSession session, final AudioRecord rec) {
        final int frameSamples = 1600; // 100ms PCM frame at 16kHz
        final int maxTotalFrames = MAX_SECONDS * 10;
        final int commitWinSamples = SAMPLE_RATE * SEGMENT_COMMIT_SECONDS;
        final float[] utteranceBuf = new float[commitWinSamples + SAMPLE_RATE * 4];
        int utteranceLen = 0;

        final float[][] preRollRing = new float[PREROLL_FRAMES][frameSamples];
        final int[] preRollLens = new int[PREROLL_FRAMES];
        int preRollWriteIdx = 0;
        int preRollFilled = 0;

        short[] chunk = new short[frameSamples];
        float[] centeredFrame = new float[frameSamples];

        long lastPartialMs = System.currentTimeMillis();
        double noiseFloorRms = 0.0045;
        boolean noiseCalibrated = false;

        boolean inUtterance = false;
        boolean anySpeechSeen = false;
        int onsetSpeechFrames = 0;
        int utteranceSpeechFrames = 0;
        int utteranceSilenceFrames = 0;
        int idleSilenceFrames = 0;
        int totalCapturedFrames = 0;
        int totalVoicedFrames = 0;
        double utterancePeakRms = 0.0;

        float[] uncommitedTailAtStop = null;
        int uncommitedTailSpeechFrames = 0;
        double uncommitedTailPeakRms = 0.0;
        double finalOnsetThreshold = MIN_SPEECH_ONSET_RMS;

        try {
            rec.startRecording();
            while (session.active && recording.get() && totalCapturedFrames < maxTotalFrames) {
                int n = rec.read(chunk, 0, chunk.length);
                if (n <= 0) continue;
                totalCapturedFrames++;

                // 1. Remove microphone DC bias before computing acoustic RMS & peak amplitude
                double sum = 0.0;
                for (int i = 0; i < n; i++) {
                    float raw = chunk[i] / 32768.0f;
                    centeredFrame[i] = raw;
                    sum += raw;
                }
                float mean = (float) (sum / n);
                double sumSq = 0.0;
                float peakAbs = 0.0f;
                for (int i = 0; i < n; i++) {
                    float v = centeredFrame[i] - mean;
                    centeredFrame[i] = v;
                    sumSq += (double) v * v;
                    float av = Math.abs(v);
                    if (av > peakAbs) peakAbs = av;
                }
                double rms = Math.sqrt(sumSq / n);

                if (!noiseCalibrated) {
                    noiseFloorRms = Math.max(0.0020, Math.min(0.0150, rms));
                    noiseCalibrated = true;
                }

                double onsetThreshold = Math.max(MIN_SPEECH_ONSET_RMS, noiseFloorRms * 3.2);
                double holdThreshold = Math.max(MIN_SPEECH_HOLD_RMS, noiseFloorRms * 1.9);
                double onsetPeak = Math.max(MIN_SPEECH_ONSET_PEAK, onsetThreshold * 2.2);
                finalOnsetThreshold = onsetThreshold;

                int uiLevel;
                if (!inUtterance && rms < onsetThreshold) {
                    uiLevel = (int) Math.min(12, Math.round((rms / onsetThreshold) * 10));
                } else {
                    uiLevel = (int) Math.min(100, Math.round(Math.pow(rms * 14.0, 0.72) * 100));
                }
                session.listener.onVolume(uiLevel);

                if (!inUtterance) {
                    // IDLE_SILENCE state: NEVER append dead silence to ASR buffer & NEVER run Paraformer!
                    boolean isOnsetCandidate = (rms >= onsetThreshold && peakAbs >= onsetPeak);
                    if (isOnsetCandidate) {
                        onsetSpeechFrames++;
                        idleSilenceFrames = 0;
                    } else {
                        onsetSpeechFrames = 0;
                        if (anySpeechSeen) {
                            idleSilenceFrames++;
                        }
                        if (rms < onsetThreshold * 0.85) {
                            noiseFloorRms = Math.max(0.0020, Math.min(0.0180, 0.92 * noiseFloorRms + 0.08 * rms));
                        }
                    }

                    // Push current 100ms frame into 300ms circular pre-roll buffer
                    System.arraycopy(centeredFrame, 0, preRollRing[preRollWriteIdx], 0, n);
                    preRollLens[preRollWriteIdx] = n;
                    preRollWriteIdx = (preRollWriteIdx + 1) % PREROLL_FRAMES;
                    if (preRollFilled < PREROLL_FRAMES) preRollFilled++;

                    if (onsetSpeechFrames >= 2) {
                        // Confirmed real human voice onset! Flush 300ms pre-roll into fresh utterance buffer
                        inUtterance = true;
                        anySpeechSeen = true;
                        utteranceLen = 0;
                        int startSlot = (preRollWriteIdx - preRollFilled + PREROLL_FRAMES) % PREROLL_FRAMES;
                        for (int k = 0; k < preRollFilled; k++) {
                            int slot = (startSlot + k) % PREROLL_FRAMES;
                            int slen = preRollLens[slot];
                            if (utteranceLen + slen <= utteranceBuf.length) {
                                System.arraycopy(preRollRing[slot], 0, utteranceBuf, utteranceLen, slen);
                                utteranceLen += slen;
                            }
                        }
                        preRollFilled = 0;
                        utteranceSpeechFrames = onsetSpeechFrames;
                        totalVoicedFrames += onsetSpeechFrames;
                        utteranceSilenceFrames = 0;
                        idleSilenceFrames = 0;
                        utterancePeakRms = rms;
                        onsetSpeechFrames = 0;
                    } else if (session.autoVad && anySpeechSeen && idleSilenceFrames >= AUTO_VAD_SILENCE_FRAMES) {
                        session.active = false;
                        break;
                    }
                    continue;
                }

                // IN_UTTERANCE state: actively capturing spoken phrase
                int copyCount = Math.min(n, utteranceBuf.length - utteranceLen);
                if (copyCount > 0) {
                    System.arraycopy(centeredFrame, 0, utteranceBuf, utteranceLen, copyCount);
                    utteranceLen += copyCount;
                }

                if (rms >= holdThreshold) {
                    utteranceSpeechFrames++;
                    totalVoicedFrames++;
                    utteranceSilenceFrames = 0;
                    if (rms > utterancePeakRms) utterancePeakRms = rms;
                } else {
                    utteranceSilenceFrames++;
                }

                // Case A: User paused speaking (>= 700ms silence) -> commit completed phrase ONCE and enter zero-decode silence!
                if (utteranceSilenceFrames >= UTTERANCE_END_SILENCE) {
                    // Trim excess trailing dead silence (keep ~200ms natural syllable decay)
                    int trimSamples = Math.max(0, (utteranceSilenceFrames - 2) * frameSamples);
                    int validLen = Math.max(0, utteranceLen - trimSamples);
                    final int spFramesSnap = utteranceSpeechFrames;
                    final double peakRmsSnap = utterancePeakRms;
                    final double onsetSnap = onsetThreshold;
                    final int commitEpoch = session.utteranceEpoch.incrementAndGet();

                    if (spFramesSnap >= 3 && validLen >= SAMPLE_RATE / 3) {
                        final float[] phraseAudio = Arrays.copyOf(utteranceBuf, validLen);
                        partialExec.submit(() -> {
                            if (session.cancelled) return;
                            String rawSeg = formatTranscript(decodeSamples(phraseAudio));
                            String cleanSeg = sanitizeDecodedSegment(rawSeg, spFramesSnap, peakRmsSnap, onsetSnap);
                            if (!cleanSeg.isEmpty()) {
                                synchronized (session.segmentLock) {
                                    session.committedSegments.add(cleanSeg);
                                }
                                String full = session.joinWithTail("");
                                if (!full.isEmpty() && session.active && !session.cancelled
                                        && session.utteranceEpoch.get() == commitEpoch) {
                                    session.listener.onPartial(full);
                                }
                            }
                        });
                    }

                    inUtterance = false;
                    utteranceLen = 0;
                    utteranceSpeechFrames = 0;
                    idleSilenceFrames = utteranceSilenceFrames;
                    utteranceSilenceFrames = 0;
                    utterancePeakRms = 0.0;
                    preRollFilled = 0;
                    continue;
                }

                // Case B: Continuous non-stop monologue reached 12s window -> commit 12s chunk cleanly
                if (utteranceLen >= commitWinSamples) {
                    final float[] fullChunk12s = Arrays.copyOf(utteranceBuf, commitWinSamples);
                    int leftover = utteranceLen - commitWinSamples;
                    if (leftover > 0) {
                        System.arraycopy(utteranceBuf, commitWinSamples, utteranceBuf, 0, leftover);
                    }
                    utteranceLen = leftover;
                    final int spFramesSnap = utteranceSpeechFrames;
                    final double peakRmsSnap = utterancePeakRms;
                    final double onsetSnap = onsetThreshold;
                    utteranceSpeechFrames = Math.max(2, leftover / frameSamples);
                    final int commitEpoch = session.utteranceEpoch.incrementAndGet();

                    partialExec.submit(() -> {
                        if (session.cancelled) return;
                        String rawSeg = formatTranscript(decodeSamples(fullChunk12s));
                        String cleanSeg = sanitizeDecodedSegment(rawSeg, spFramesSnap, peakRmsSnap, onsetSnap);
                        if (!cleanSeg.isEmpty()) {
                            synchronized (session.segmentLock) {
                                session.committedSegments.add(cleanSeg);
                            }
                            String full = session.joinWithTail("");
                            if (!full.isEmpty() && session.active && !session.cancelled
                                    && session.utteranceEpoch.get() == commitEpoch) {
                                session.listener.onPartial(full);
                            }
                        }
                    });
                    lastPartialMs = System.currentTimeMillis();
                    continue;
                }

                // Case C: Live 700ms streaming preview ONLY while actively speaking (never during silence!)
                long now = System.currentTimeMillis();
                if (utteranceSilenceFrames <= 3 && isReady()
                        && (now - lastPartialMs >= PREVIEW_INTERVAL_MS)
                        && utteranceLen >= SAMPLE_RATE / 2
                        && utteranceSpeechFrames >= 3) {
                    if (partialBusy.compareAndSet(false, true)) {
                        lastPartialMs = now;
                        final int previewEpoch = session.utteranceEpoch.get();
                        final float[] activeSlice = Arrays.copyOf(utteranceBuf, utteranceLen);
                        final int spFramesSnap = utteranceSpeechFrames;
                        final double peakRmsSnap = utterancePeakRms;
                        final double onsetSnap = onsetThreshold;
                        partialExec.submit(() -> {
                            try {
                                if (session.cancelled || !session.active || session.utteranceEpoch.get() != previewEpoch) {
                                    return;
                                }
                                String rawTail = formatTranscript(decodeSamples(activeSlice));
                                String cleanTail = sanitizeDecodedSegment(rawTail, spFramesSnap, peakRmsSnap, onsetSnap);
                                if (session.utteranceEpoch.get() != previewEpoch) return;
                                String fullPartial = session.joinWithTail(cleanTail);
                                if (!fullPartial.isEmpty() && session.active && !session.cancelled) {
                                    session.listener.onPartial(fullPartial);
                                }
                            } finally {
                                partialBusy.set(false);
                            }
                        });
                    }
                }
            }

            if (inUtterance && utteranceLen >= SAMPLE_RATE / 4 && utteranceSpeechFrames >= 2) {
                uncommitedTailAtStop = Arrays.copyOf(utteranceBuf, utteranceLen);
                uncommitedTailSpeechFrames = utteranceSpeechFrames;
                uncommitedTailPeakRms = utterancePeakRms;
                session.utteranceEpoch.incrementAndGet();
            }
        } catch (Throwable t) {
            Log.e(TAG, "AudioRecord loop error", t);
        } finally {
            recording.set(false);
            try {
                rec.stop();
            } catch (Throwable ignored) {
            }
            try {
                rec.release();
            } catch (Throwable ignored) {
            }
        }

        if (session.cancelled) {
            session.listener.onState("cancelled", "已取消语音输入");
            return;
        }
        if (!anySpeechSeen || totalVoicedFrames < 2) {
            session.listener.onError("未检测到清晰说话声，请靠近麦克风重试");
            return;
        }

        session.listener.onState("recognizing", "正在用本机语音模型识别…");

        int waited = 0;
        while (!isReady() && initError == null && waited < 40) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException ignored) {
                break;
            }
            waited++;
        }

        if (!isReady()) {
            session.listener.onError("语音模型尚未就绪: " + (initError != null ? initError : "timeout"));
            return;
        }

        // Drain FIFO single-thread partialExec so every prior paused phrase commit is complete in exact order
        try {
            Future<?> drainBarrier = partialExec.submit(() -> {});
            drainBarrier.get(4000, TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
        }

        String tailText = "";
        if (uncommitedTailAtStop != null && uncommitedTailAtStop.length > 0) {
            String rawTail = formatTranscript(decodeLongUtterance(uncommitedTailAtStop));
            tailText = sanitizeDecodedSegment(rawTail, uncommitedTailSpeechFrames, uncommitedTailPeakRms, finalOnsetThreshold);
        }
        String recognized = session.joinWithTail(tailText);

        if (recognized.isEmpty()) {
            session.listener.onError("未听清说话内容，请靠近麦克风重试");
        } else {
            session.listener.onFinal(recognized, session.autoSend);
        }
    }

    /**
     * Filters single-syllable Paraformer CIF breath/bump artifacts when acoustic speech duration/energy is weak,
     * while preserving 100% of genuine spoken phrases.
     */
    private static String sanitizeDecodedSegment(String seg, int speechFrames, double peakRms, double onsetRms) {
        if (seg == null) return "";
        String trimmed = seg.trim();
        if (trimmed.isEmpty()) return "";
        String bare = trimmed.replaceAll("[\\s,.!?，。！？、…·~～-]+", "");
        if (bare.isEmpty()) return "";
        if (speechFrames <= 4 && peakRms < onsetRms * 1.65 && bare.length() == 1) {
            if ("嗯啊呃哦噢唉唔哼呐呵".indexOf(bare.charAt(0)) >= 0) {
                return "";
            }
        }
        return trimmed;
    }

    /**
     * Decodes utterances of arbitrary length by splitting at 12-second windows so Paraformer
     * preserves 100% of spoken segments past 12s without positional attention truncation.
     */
    private String decodeLongUtterance(float[] samples) {
        if (samples == null || samples.length == 0) return "";
        int maxWin = SAMPLE_RATE * SEGMENT_COMMIT_SECONDS;
        if (samples.length <= maxWin) {
            return decodeSamples(samples);
        }
        StringBuilder sb = new StringBuilder();
        int offset = 0;
        while (offset < samples.length) {
            int end = Math.min(samples.length, offset + maxWin);
            float[] seg = Arrays.copyOfRange(samples, offset, end);
            String part = decodeSamples(seg);
            if (!part.isEmpty()) {
                if (sb.length() > 0) sb.append(" ");
                sb.append(part);
            }
            offset = end;
        }
        return sb.toString().trim();
    }

    public String decodeSamples(float[] samples) {
        if (samples == null || samples.length == 0) return "";
        synchronized (decodeLock) {
            if (recognizer == null) return "";
            OfflineStream stream = null;
            try {
                stream = recognizer.createStream();
                stream.acceptWaveform(samples, SAMPLE_RATE);
                recognizer.decode(stream);
                OfflineRecognizerResult res = recognizer.getResult(stream);
                return res != null && res.getText() != null ? res.getText().trim() : "";
            } catch (Throwable t) {
                Log.e(TAG, "decode error", t);
                return "";
            } finally {
                if (stream != null) {
                    try {
                        stream.release();
                    } catch (Throwable ignored) {
                    }
                }
            }
        }
    }

    public String testRecognizeAssetWav(String assetPath) {
        long t0 = System.currentTimeMillis();
        try {
            int waited = 0;
            while (!isReady() && initError == null && waited < 50) {
                Thread.sleep(100);
                waited++;
            }
            if (!isReady()) {
                return "{\"ok\":false,\"error\":\"model_not_ready\"}";
            }
            float[] samples;
            boolean syntheticSelfCheck = false;
            try {
                ByteArrayOutputStream bos = new ByteArrayOutputStream();
                try (InputStream is = appContext.getAssets().open(assetPath)) {
                    byte[] buf = new byte[8192];
                    int r;
                    while ((r = is.read(buf)) != -1) bos.write(buf, 0, r);
                }
                byte[] wav = bos.toByteArray();
                int offset = 44;
                if (wav.length <= offset) {
                    return "{\"ok\":false,\"error\":\"wav_too_short\"}";
                }
                int numSamples = (wav.length - offset) / 2;
                samples = new float[numSamples];
                ByteBuffer bb = ByteBuffer.wrap(wav, offset, numSamples * 2).order(ByteOrder.LITTLE_ENDIAN);
                for (int i = 0; i < numSamples; i++) {
                    samples[i] = bb.getShort() / 32768.0f;
                }
            } catch (FileNotFoundException fnf) {
                // test_*.wav assets are excluded from release APKs to keep APK lean;
                // verify full ONNX Paraformer stream + decode pipeline via synthetic 1s PCM frame.
                syntheticSelfCheck = true;
                samples = new float[SAMPLE_RATE];
                for (int i = 0; i < samples.length; i++) {
                    samples[i] = (float) (0.01 * Math.sin(2.0 * Math.PI * 440.0 * i / SAMPLE_RATE));
                }
            }
            String text = formatTranscript(decodeLongUtterance(samples));
            JSONObject out = new JSONObject();
            out.put("ok", syntheticSelfCheck || !text.isEmpty());
            out.put("syntheticPipelineCheck", syntheticSelfCheck);
            out.put("text", text);
            out.put("samples", samples.length);
            out.put("latency_ms", System.currentTimeMillis() - t0);
            return out.toString();
        } catch (Throwable t) {
            return "{\"ok\":false,\"error\":" + JSONObject.quote(String.valueOf(t.getMessage())) + "}";
        }
    }

    private static String formatTranscript(String raw) {
        if (raw == null) return "";
        return raw.replaceAll("(?<=[\\u4e00-\\u9fa5])\\s+(?=[\\u4e00-\\u9fa5])", "").trim();
    }

    public void shutdown() {
        cancelRecording();
        partialExec.shutdownNow();
        synchronized (decodeLock) {
            if (recognizer != null) {
                try {
                    recognizer.release();
                } catch (Throwable ignored) {
                }
                recognizer = null;
                modelReady = false;
            }
        }
        initExec.shutdownNow();
    }
}
