import { DOCUMENT } from '@angular/common';
import { Injectable, OnDestroy, inject } from '@angular/core';

/**
 * Short synthesised "tick" played when the visitor clicks something interactive.
 *
 * The sound is generated with the Web Audio API at the moment of the click: a
 * 30 ms noise burst shaped by a high-pass filter. Nothing is downloaded and
 * nothing plays until a real click happens, so a page load can never be blocked
 * by the browser's autoplay policy.
 */
const CLICK_DURATION_S = 0.03;
const CLICK_ATTACK_S = 0.0002;
const CLICK_GAIN = 0.11;

@Injectable({ providedIn: 'root' })
export class ClickSoundService implements OnDestroy {
  private readonly document = inject(DOCUMENT);
  private context: AudioContext | null = null;
  private clickListenerAttached = false;

  /** Play the click tick. Silently does nothing where Web Audio is unavailable. */
  play(): void {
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
    highPass.frequency.setValueAtTime(1900, now);

    const lowPass = context.createBiquadFilter();
    lowPass.type = 'lowpass';
    lowPass.frequency.setValueAtTime(15000, now);

    const gain = context.createGain();
    gain.gain.setValueAtTime(CLICK_GAIN, now);
    gain.gain.exponentialRampToValueAtTime(0.0001, now + 0.011);

    source.connect(highPass);
    highPass.connect(lowPass);
    lowPass.connect(gain);
    gain.connect(context.destination);

    source.start(now);
    source.stop(now + CLICK_DURATION_S);
  }

  /**
   * Play the tick for clicks on interactive elements, wherever they are on the
   * page. Called once by the root component.
   */
  listenForClicks(): void {
    if (this.clickListenerAttached) {
      return;
    }
    this.clickListenerAttached = true;
    this.document.addEventListener('click', this.onDocumentClick, { capture: true });
  }

  ngOnDestroy(): void {
    this.document.removeEventListener('click', this.onDocumentClick, { capture: true });
    void this.context?.close();
    this.context = null;
  }

  private readonly onDocumentClick = (event: MouseEvent): void => {
    if (!event.isTrusted) {
      return;
    }
    const target = event.target;
    if (!(target instanceof Element)) {
      return;
    }
    if (target.closest(INTERACTIVE_SELECTOR)) {
      this.play();
    }
  };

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
