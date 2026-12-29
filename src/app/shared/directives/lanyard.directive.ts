import { DOCUMENT } from '@angular/common';
import {
  AfterViewInit,
  Directive,
  ElementRef,
  OnDestroy,
  inject,
} from '@angular/core';

/** Damped pendulum physics for the ID badge hanging on the about section. */
const INITIAL_ANGLE = 4;
const MAX_ANGLE = 70;
const GRAVITY = 0.16;
const DAMPING = 0.94;

const IDLE_SWAY_AMPLITUDE = 3;
const IDLE_SWAY_PERIOD_S = 3.6;

const SPIN_SPEED = 1.4;
const SPIN_DURATION_MS = 1200;

const MAX_PULL = 150;
const STRAP_HEIGHT = 200;
const PULL_STIFFNESS = 0.1;
const PULL_DAMPING = 0.93;
const BOB_AMPLITUDE = 4;
const BOB_PERIOD_S = 1.8;

const FLIP_FLING_SPEED = 1.2;
const FLIP_PULL_DISTANCE = 60;
const FLIP_TURN_MS = 1500;

const POINTER_SAMPLE_WINDOW_MS = 120;
const POINTER_SAMPLE_MAX_AGE_MS = 80;

interface AngleSample {
  readonly angle: number;
  readonly time: number;
}

interface PointerSample {
  readonly x: number;
  readonly y: number;
  readonly time: number;
}

interface TimedOffset {
  readonly startedAt: number;
}

const clamp = (value: number, min: number, max: number): number =>
  Math.max(min, Math.min(max, value));

@Directive({ selector: '[appLanyard]' })
export class LanyardDirective implements AfterViewInit, OnDestroy {
  private readonly wrapper = inject<ElementRef<HTMLDivElement>>(ElementRef);
  private readonly document = inject(DOCUMENT);

  private badge!: HTMLDivElement;
  private strap: HTMLDivElement | null = null;
  /** The strap's laid-out height, measured from the element so the stretch maths
   *  always matches what is on screen whatever the CSS or a media query sets. */
  private strapBaseHeight = STRAP_HEIGHT;
  private hardware: HTMLDivElement | null = null;
  private card: HTMLDivElement | null = null;

  private readonly prefersReducedMotion =
    window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  private angle = this.prefersReducedMotion ? 0 : INITIAL_ANGLE;
  private omega = 0;
  private idle = this.prefersReducedMotion ? 0 : 1;

  private isDragging = false;
  private pull = 0;
  private pullVelocity = 0;
  private pullTarget = 0;
  private grabY = 0;

  private spin: (TimedOffset & { direction: number }) | null = null;
  private flipTurn: TimedOffset | null = null;
  /** Hover lift: the card rises a little while the pointer is over the lanyard. */
  private lift = 0;
  private liftTarget = 0;
  private flipExtra = 0;
  private lastShowBack = false;

  private readonly angleHistory: AngleSample[] = [];
  private readonly pointerSamples: PointerSample[] = [];

  private animationFrameId = 0;
  private readonly cleanups: (() => void)[] = [];

  ngAfterViewInit(): void {
    const root = this.wrapper.nativeElement;
    const badge = root.querySelector<HTMLDivElement>('#idBadge');
    if (!badge) {
      return;
    }
    this.badge = badge;
    this.strap = root.querySelector<HTMLDivElement>('.lanyard-strap');
    this.hardware = root.querySelector<HTMLDivElement>('.lanyard-hardware');
    this.card = root.querySelector<HTMLDivElement>('.id-card-holder');

    if (this.strap) {
      this.strap.style.transformOrigin = '50% 0px';
      this.measureStrap();
    }
    this.setAnchor();
    badge.style.transformOrigin = '50% 0px';
    badge.style.transform = `rotate(${this.angle}deg)`;

    requestAnimationFrame(() => {
      this.setAnchor();
      requestAnimationFrame(() => {
        root.style.opacity = '1';
      });
    });

    this.listen(window, 'resize', () => {
      this.setAnchor();
      this.measureStrap();
    });
    this.listen(window, 'mousemove', (event) => this.onPointerMove(event as MouseEvent));
    this.listen(window, 'mouseup', () => this.endDrag());
    this.listen(window, 'touchmove', (event) => this.onTouchMove(event as TouchEvent), {
      passive: true,
    });
    this.listen(window, 'touchend', () => this.endDrag());
    this.listen(badge, 'mousedown', (event) => this.startMouseDrag(event as MouseEvent));
    this.listen(badge, 'touchstart', (event) => this.startTouchDrag(event as TouchEvent), {
      passive: true,
    });
    this.listen(badge, 'mouseenter', () => {
      this.liftTarget = -10;
    });
    this.listen(badge, 'mouseleave', () => {
      this.liftTarget = 0;
    });

    this.animationFrameId = requestAnimationFrame(() => this.frame());
  }

  ngOnDestroy(): void {
    cancelAnimationFrame(this.animationFrameId);
    for (const cleanup of this.cleanups) {
      cleanup();
    }
  }

  private listen(
    target: EventTarget,
    type: string,
    handler: (event: Event) => void,
    options?: AddEventListenerOptions,
  ): void {
    target.addEventListener(type, handler, options);
    this.cleanups.push(() => target.removeEventListener(type, handler, options));
  }

  /** Keeps the stretch ratio tied to the strap's real height, so its lower end
   *  stays welded to the hardware and the card at every pull distance. */
  private measureStrap(): void {
    if (!this.strap) {
      return;
    }
    const height = this.strap.offsetHeight;
    if (height > 0) {
      this.strapBaseHeight = height;
    }
  }

  private setAnchor(): void {
    const root = this.wrapper.nativeElement;
    root.style.left = '50%';
    root.style.transform = 'translateX(-50%)';
  }

  private getPivot(): { x: number; y: number } {
    const rect = this.wrapper.nativeElement.getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top };
  }

  private startMouseDrag(event: MouseEvent): void {
    if (this.spin) {
      return;
    }
    this.beginDrag(event.clientX, event.clientY);
    this.badge.style.cursor = 'grabbing';
    event.preventDefault();
  }

  private startTouchDrag(event: TouchEvent): void {
    const touch = event.touches[0];
    if (this.spin || !touch) {
      return;
    }
    this.beginDrag(touch.clientX, touch.clientY);
  }

  private beginDrag(clientX: number, clientY: number): void {
    const now = performance.now();
    this.isDragging = true;
    this.angleHistory.length = 0;
    this.angleHistory.push({ angle: this.angle, time: now });
    this.pointerSamples.length = 0;
    this.pointerSamples.push({ x: clientX, y: clientY, time: now });
    this.grabY = clientY;
    this.pullTarget = 0;
  }

  private onPointerMove(event: MouseEvent): void {
    if (!this.isDragging) {
      return;
    }
    this.trackDrag(event.clientX, event.clientY);
  }

  private onTouchMove(event: TouchEvent): void {
    const touch = event.touches[0];
    if (!this.isDragging || !touch) {
      return;
    }
    this.trackDrag(touch.clientX, touch.clientY);
  }

  private trackDrag(clientX: number, clientY: number): void {
    const pivot = this.getPivot();
    const rawAngle = -Math.atan2(clientX - pivot.x, clientY - pivot.y) * (180 / Math.PI);
    this.angle = clamp(rawAngle, -MAX_ANGLE, MAX_ANGLE);

    const now = performance.now();
    this.angleHistory.push({ angle: this.angle, time: now });
    if (this.angleHistory.length > 6) {
      this.angleHistory.shift();
    }
    this.pointerSamples.push({ x: clientX, y: clientY, time: now });
    if (this.pointerSamples.length > 10) {
      this.pointerSamples.shift();
    }

    this.pullTarget = clamp(clientY - this.grabY, 0, MAX_PULL);
  }

  private endDrag(): void {
    if (!this.isDragging) {
      return;
    }
    this.isDragging = false;
    this.badge.style.cursor = 'grab';
    this.release();
  }

  private release(): void {
    const now = performance.now();
    let velocityX = 0;
    let velocityY = 0;

    const lastSample = this.pointerSamples[this.pointerSamples.length - 1];
    if (this.pointerSamples.length >= 2 && lastSample && now - lastSample.time <= POINTER_SAMPLE_MAX_AGE_MS) {
      const recent = this.pointerSamples.filter(
        (sample) => now - sample.time <= POINTER_SAMPLE_WINDOW_MS,
      );
      const first = recent[0];
      const last = recent[recent.length - 1];
      if (recent.length >= 2 && first && last) {
        const deltaTime = last.time - first.time;
        if (deltaTime > 0) {
          velocityX = (last.x - first.x) / deltaTime;
          velocityY = (last.y - first.y) / deltaTime;
        }
      }
    }

    this.pullVelocity = clamp(velocityY * 4, -25, 25);

    const flungDown =
      velocityY >= FLIP_FLING_SPEED && velocityY > 1.3 * Math.abs(velocityX);
    // The card's reverse has no designed face yet, so it never turns over.
    const FLIP_ENABLED = false;
    if (
      FLIP_ENABLED &&
      !this.prefersReducedMotion &&
      (flungDown || this.pull > FLIP_PULL_DISTANCE) &&
      !this.flipTurn
    ) {
      this.flipTurn = { startedAt: performance.now() };
    }

    if (
      !this.prefersReducedMotion &&
      Math.abs(velocityX) >= SPIN_SPEED &&
      Math.abs(velocityX) > 1.3 * Math.abs(velocityY)
    ) {
      this.spin = { direction: velocityX > 0 ? -1 : 1, startedAt: now };
      this.omega = 0;
    } else if (!this.prefersReducedMotion && this.angleHistory.length >= 2) {
      const first = this.angleHistory[0];
      const last = this.angleHistory[this.angleHistory.length - 1];
      const deltaTime = Math.max(8, last.time - first.time);
      this.omega = clamp(((last.angle - first.angle) / deltaTime) * 18, -14, 14);
    } else {
      this.omega = 0;
    }
  }

  private frame(): void {
    if (this.prefersReducedMotion) {
      this.idle = 0;
    } else if (this.isDragging || this.spin) {
      this.idle += (0 - this.idle) * 0.25;
    } else {
      this.idle += (1 - this.idle) * 0.03;
    }

    if (!this.isDragging) {
      if (!this.prefersReducedMotion) {
        if (Math.abs(this.angle) > 0.02 || Math.abs(this.omega) > 0.002) {
          const alpha = -GRAVITY * Math.sin(this.angle * (Math.PI / 180));
          this.omega = (this.omega + alpha) * DAMPING;
          this.angle += this.omega;
        } else {
          this.angle = 0;
          this.omega = 0;
        }
      } else {
        this.angle = 0;
        this.omega = 0;
      }

      this.pullVelocity = (this.pullVelocity - PULL_STIFFNESS * this.pull) * PULL_DAMPING;
      this.pull += this.pullVelocity;
      if (Math.abs(this.pull) < 0.05 && Math.abs(this.pullVelocity) < 0.05) {
        this.pull = 0;
        this.pullVelocity = 0;
      }
    } else {
      this.pull += (this.pullTarget - this.pull) * 0.4;
      this.pullVelocity = 0;
    }

    const now = performance.now();
    const sway =
      IDLE_SWAY_AMPLITUDE *
      this.idle *
      Math.sin((now / 1000) * ((2 * Math.PI) / IDLE_SWAY_PERIOD_S));

    let spinOffset = 0;
    if (this.spin) {
      const progress = Math.min(1, (now - this.spin.startedAt) / SPIN_DURATION_MS);
      const c1 = 1.1;
      const c3 = c1 + 1;
      const diff = progress - 1;
      const eased = 1 + c3 * diff * diff * diff + c1 * diff * diff;
      spinOffset = this.spin.direction * 360 * eased;
      if (progress >= 1) {
        this.spin = null;
        spinOffset = 0;
      }
    }

    if (this.flipTurn) {
      const progress = Math.min(1, (now - this.flipTurn.startedAt) / FLIP_TURN_MS);
      const eased =
        progress < 0.5
          ? 4 * progress * progress * progress
          : 1 - Math.pow(-2 * progress + 2, 3) / 2;
      this.flipExtra = 360 * eased;
      if (progress >= 1) {
        this.flipTurn = null;
        this.flipExtra = 0;
      }
    }

    this.lift += (this.liftTarget - this.lift) * 0.12;
    this.badge.style.transform = `rotate(${this.angle + sway + spinOffset}deg)`;

    const bob = this.prefersReducedMotion
      ? 0
      : BOB_AMPLITUDE * this.idle * Math.sin((now / 1000) * ((2 * Math.PI) / BOB_PERIOD_S));
    const offset = this.pull + bob;
    const tilt = this.prefersReducedMotion ? 0 : clamp(offset * 0.3, -22, 22);
    const flip = tilt + this.flipExtra;

    const normalizedFlip = ((flip % 360) + 360) % 360;
    const showBack = normalizedFlip > 90 && normalizedFlip < 270;
    if (this.card && showBack !== this.lastShowBack) {
      this.card.classList.toggle('show-back', showBack);
      this.lastShowBack = showBack;
    }

    if (this.strap) {
      const scaleY = Math.max(0.1, (this.strapBaseHeight + offset) / this.strapBaseHeight);
      this.strap.style.transform = `scaleY(${scaleY})`;
    }
    if (this.hardware) {
      this.hardware.style.transform = `translateY(${offset}px)`;
    }
    if (this.card) {
      this.card.style.transform = `translateY(${offset + this.lift}px) perspective(900px) rotateY(${flip}deg)`;
    }

    this.animationFrameId = requestAnimationFrame(() => this.frame());
  }
}
