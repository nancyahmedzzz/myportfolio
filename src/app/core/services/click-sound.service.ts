import { DOCUMENT } from '@angular/common';
import { Injectable, OnDestroy, inject } from '@angular/core';

/**
 * Short synthesised "tick" played on every click anywhere on the page.
 *
 * The shape is taken from the reference recording she pointed at rather than
 * picked by ear: its ticks open over about 2 ms, are gone within 25 ms, carry
 * their energy between roughly 2.5 and 9 kHz, and ring lightly near 1.8 kHz.
 * So the noise burst here is band-limited to that window and a quiet 1.8 kHz
 * sine gives it the same little body. Nothing is downloaded, and the audio
 * context is only created inside a real user gesture, so a page load can never
 * be blocked by the browser's autoplay policy and nothing plays before the
 * first press.
 */
const CLICK_DURATION_S = 0.05;
const CLICK_ATTACK_S = 0.002;
const CLICK_DECAY_S = 0.022;
const CLICK_GAIN = 0.42;
/** The reference ticks ring near 1.8 kHz; this is that body, well under the noise. */
const CLICK_BODY_HZ = 1800;
const CLICK_BODY_GAIN = 0.3;
const CLICK_BODY_DECAY_S = 0.018;

/** Minimum gap between two ticks, so fast clicking stays one sound per press. */
const MIN_GAP_MS = 60;

@Injectable({ providedIn: 'root' })
export class ClickSoundService implements OnDestroy {
  private readonly document = inject(DOCUMENT);
  private context: AudioContext | null = null;
  private listenersAttached = false;
  private lastPlayedAt = Number.NEGATIVE_INFINITY;
  /** One tick per gesture: a new press starts a new gesture, and anything that
   *  fires later inside the same press (the card flip on pointerup) is quiet. */
  private gesture = 0;
  private soundedGesture = -1;

  /** Play the click tick. Silently does nothing where Web Audio is unavailable. */
  play(): void {
    if (this.soundedGesture === this.gesture) {
      return;
    }
    const nowMs = performance.now();
    if (nowMs - this.lastPlayedAt < MIN_GAP_MS) {
      return;
    }
    this.lastPlayedAt = nowMs;
    this.soundedGesture = this.gesture;

    const context = this.ensureContext();
    if (!context) {
      return;
    }

    const now = context.currentTime;
    const frames = Math.max(1, Math.ceil(context.sampleRate * CLICK_DURATION_S));
    const buffer = context.createBuffer(1, frames, context.sampleRate);
    const samples = buffer.getChannelData(0);
    const attackFrames = Math.max(1, Math.floor(context.sampleRate * CLICK_ATTACK_S));

    for (let index = 0; index < frames; index += 1) {
      const envelope = Math.min(1, index / attackFrames);
      samples[index] = (Math.random() * 2 - 1) * envelope;
    }

    const source = context.createBufferSource();
    source.buffer = buffer;

    const highPass = context.createBiquadFilter();
    highPass.type = 'highpass';
    highPass.frequency.setValueAtTime(2200, now);

    const lowPass = context.createBiquadFilter();
    lowPass.type = 'lowpass';
    lowPass.frequency.setValueAtTime(6500, now);

    const gain = context.createGain();
    gain.gain.setValueAtTime(CLICK_GAIN, now);
    gain.gain.exponentialRampToValueAtTime(0.0001, now + CLICK_DECAY_S);

    source.connect(highPass);
    highPass.connect(lowPass);
    lowPass.connect(gain);
    gain.connect(context.destination);

    source.start(now);
    source.stop(now + CLICK_DURATION_S);

    // The body: a short, quiet sine at the pitch the reference ticks ring at.
    const body = context.createOscillator();
    body.type = 'sine';
    body.frequency.setValueAtTime(CLICK_BODY_HZ, now);

    const bodyGain = context.createGain();
    bodyGain.gain.setValueAtTime(CLICK_BODY_GAIN, now);
    bodyGain.gain.exponentialRampToValueAtTime(0.0001, now + CLICK_BODY_DECAY_S);

    body.connect(bodyGain);
    bodyGain.connect(context.destination);
    body.start(now);
    body.stop(now + CLICK_BODY_DECAY_S);
  }

  /**
   * Play the tick for a press anywhere on the page, empty background included.
   * Called once by the root component. Keyboard activation of a control still
   * ticks, so the page is not silent for a keyboard visitor.
   */
  listenForClicks(): void {
    if (this.listenersAttached) {
      return;
    }
    this.listenersAttached = true;
    this.document.addEventListener('pointerdown', this.onPointerDown, { capture: true, passive: true });
    this.document.addEventListener('keydown', this.onKeyDown, { capture: true });
  }

  ngOnDestroy(): void {
    this.document.removeEventListener('pointerdown', this.onPointerDown, { capture: true });
    this.document.removeEventListener('keydown', this.onKeyDown, { capture: true });
    void this.context?.close();
    this.context = null;
  }

  /** Primary button only: right-click and middle-click stay silent. */
  private readonly onPointerDown = (event: PointerEvent): void => {
    if (!event.isTrusted || event.button !== 0) {
      return;
    }
    this.startGesture();
  };

  private readonly onKeyDown = (event: KeyboardEvent): void => {
    if (!event.isTrusted) {
      return;
    }
    if (event.key !== 'Enter' && event.key !== ' ' && event.key !== 'Spacebar') {
      return;
    }
    const target = event.target;
    if (target instanceof Element && target.closest(INTERACTIVE_SELECTOR)) {
      this.startGesture();
    }
  };

  private startGesture(): void {
    this.gesture += 1;
    this.play();
  }

  private ensureContext(): AudioContext | null {
    const AudioContextCtor =
      window.AudioContext ?? (window as unknown as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext;
    if (!AudioContextCtor) {
      return null;
    }
    if (!this.context) {
      try {
        this.context = new AudioContextCtor();
      } catch {
        return null;
      }
    }
    if (this.context.state === 'suspended') {
      void this.context.resume();
    }
    return this.context;
  }
}

const INTERACTIVE_SELECTOR = [
  'a[href]',
  'button',
  '[role="button"]',
  '.proj-card',
  '.proj-dot',
  '.carousel-top-btn',
  '.service-card',
  '.connect-row',
  '.hero-scroll-cue',
  '.nav-cta-btn',
].join(', ');
