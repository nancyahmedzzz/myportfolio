import {
  AfterViewInit,
  Directive,
  ElementRef,
  OnDestroy,
  inject,
} from '@angular/core';

/**
 * Lanyard physics for the ID badge in the about section.
 *
 * The badge hangs from a ribbon modelled as a short chain of point masses
 * (a rope) pinned to the metal bracket. Gravity, spring tension and air drag
 * make it swing and bounce; the card follows the end of the rope as a rigid
 * body with its own angular momentum, so it trails, overshoots and settles like
 * something actually hanging there. Dragging the card moves the rope end
 * directly, which bends the ribbon and whips it on release.
 *
 * Everything is rendered from the simulated points: the ribbon is drawn as a
 * filled path along the rope, and the card is transformed to the rope end.
 * With no input the simulation settles to a straight hang, which is exactly the
 * layout the card has in the stylesheet.
 */

/** Number of rope segments between the bracket and the card clip. */
const ROPE_SEGMENTS = 8;
const GRAVITY = 2600;
const AIR_DRAG = 0.35;
const CONSTRAINT_PASSES = 6;
const CONSTRAINT_STIFFNESS = 0.9;
const MAX_STEP_S = 1 / 30;

/** Slow side-to-side push that keeps the badge breathing while idle. */
const BREEZE_ACCELERATION = 260;
const BREEZE_PERIOD_S = 3.6;

/** Angular spring that pulls the card back to the direction of the ribbon. */
const CARD_ANGLE_STIFFNESS = 70;
const CARD_ANGLE_DAMPING = 7.5;
const CARD_MAX_ANGLE = 150;

/** Depth twist, so a swing reads as 3D rather than a flat rotation. */
const TWIST_PER_VELOCITY = 0.055;
const TWIST_MAX = 26;

const FLIP_PULL_DISTANCE = 60;
const FLIP_FLING_SPEED = 1.2;
const FLIP_TURN_MS = 1500;

const RIBBON_HALF_WIDTH = 19;
const RIBBON_STITCH_INSET = 0.5;
const RIBBON_SAMPLES_PER_SEGMENT = 6;

const POINTER_WINDOW_MS = 120;
const POINTER_MAX_AGE_MS = 80;

interface Point {
  x: number;
  y: number;
}

interface Node extends Point {
  previousX: number;
  previousY: number;
  velocityX: number;
  velocityY: number;
}

interface PointerSample extends Point {
  time: number;
}

const clamp = (value: number, min: number, max: number): number =>
  Math.max(min, Math.min(max, value));

const wrapDegrees = (value: number): number => {
  let angle = value % 360;
  if (angle > 180) {
    angle -= 360;
  }
  if (angle < -180) {
    angle += 360;
  }
  return angle;
};

@Directive({ selector: '[appLanyard]' })
export class LanyardDirective implements AfterViewInit, OnDestroy {
  private readonly wrapper = inject<ElementRef<HTMLDivElement>>(ElementRef);

  private badge!: HTMLDivElement;
  private rig!: HTMLDivElement;
  private card!: HTMLDivElement;
  private ribbon!: SVGElement;
  private ribbonBody!: SVGPathElement;
  private ribbonShade!: SVGPathElement;
  private ribbonCenterline!: SVGPathElement;
  private ribbonWeave!: SVGPathElement;
  private ribbonLogo!: SVGGElement;
  private stitchLeft!: SVGPathElement;
  private stitchRight!: SVGPathElement;

  private readonly prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  private strapLength = 200;
  private nodes: Node[] = [];
  private anchor: Point = { x: 0, y: 0 };

  private angle = 0;
  private omega = 0;
  private twist = 0;
  private pull = 0;

  private isDragging = false;
  private grabOffset: Point = { x: 0, y: 0 };
  private dragTarget: Point | null = null;
  private readonly pointerSamples: PointerSample[] = [];

  private flipTurnStartedAt = 0;
  private flipExtra = 0;
  private lastShowBack = false;

  private lastFrameTime = 0;
  private animationFrameId = 0;
  private readonly cleanups: (() => void)[] = [];

  ngAfterViewInit(): void {
    const root = this.wrapper.nativeElement;
    const badge = root.querySelector<HTMLDivElement>('#idBadge');
    if (!badge) {
      return;
    }
    this.badge = badge;
    const rig = root.querySelector<HTMLDivElement>('#lanyardRig');
    const card = root.querySelector<HTMLDivElement>('.id-card-holder');
    const ribbon = root.querySelector<SVGElement>('#lanyardRibbon');
    if (!rig || !card || !ribbon) {
      return;
    }
    this.rig = rig;
    this.card = card;
    this.ribbon = ribbon;
    this.ribbonBody = ribbon.querySelector<SVGPathElement>('.ribbon-body')!;
    this.ribbonShade = ribbon.querySelector<SVGPathElement>('.ribbon-shade')!;
    this.ribbonCenterline = ribbon.querySelector<SVGPathElement>('#ribbonCenterline')!;
    this.ribbonWeave = ribbon.querySelector<SVGPathElement>('.ribbon-weave')!;
    this.ribbonLogo = ribbon.querySelector<SVGGElement>('#ribbonLogo')!;
    this.stitchLeft = ribbon.querySelector<SVGPathElement>('.ribbon-stitch-left')!;
    this.stitchRight = ribbon.querySelector<SVGPathElement>('.ribbon-stitch-right')!;

    this.measure();
    this.resetRope();
    this.render();

    requestAnimationFrame(() => {
      this.measure();
      this.resetRope();
      this.render();
      requestAnimationFrame(() => {
        root.style.opacity = '1';
      });
    });

    this.listen(window, 'resize', () => {
      this.measure();
      if (!this.isDragging) {
        this.resetRope();
      }
    });
    this.listen(card, 'pointerdown', (event) => this.onPointerDown(event as PointerEvent));
    this.listen(window, 'pointermove', (event) => this.onPointerMove(event as PointerEvent));
    this.listen(window, 'pointerup', () => this.endDrag());
    this.listen(window, 'pointercancel', () => this.endDrag());

    this.lastFrameTime = performance.now();
    this.animationFrameId = requestAnimationFrame((time) => this.frame(time));
  }

  ngOnDestroy(): void {
    cancelAnimationFrame(this.animationFrameId);
    for (const cleanup of this.cleanups) {
      cleanup();
    }
  }

  private listen(target: EventTarget, type: string, handler: (event: Event) => void): void {
    target.addEventListener(type, handler);
    this.cleanups.push(() => target.removeEventListener(type, handler));
  }

  private measure(): void {
    const strap = this.wrapper.nativeElement.querySelector<HTMLElement>('.lanyard-strap');
    this.strapLength = strap?.offsetHeight || 200;
    const badgeRect = this.badge.getBoundingClientRect();
    const rootRect = this.wrapper.nativeElement.getBoundingClientRect();
    this.anchor = { x: badgeRect.left - rootRect.left + badgeRect.width / 2, y: badgeRect.top - rootRect.top };
  }

  private resetRope(): void {
    const segment = this.strapLength / ROPE_SEGMENTS;
    this.nodes = Array.from({ length: ROPE_SEGMENTS + 1 }, (_, index) => ({
      x: 0,
      y: index * segment,
      previousX: 0,
      previousY: index * segment,
      velocityX: 0,
      velocityY: 0,
    }));
    this.angle = 0;
    this.omega = 0;
    this.twist = 0;
    this.pull = 0;
  }

  private get segmentRest(): number {
    return this.strapLength / ROPE_SEGMENTS;
  }

  private onPointerDown(event: PointerEvent): void {
    if (event.button !== 0 && event.pointerType === 'mouse') {
      return;
    }
    const rect = this.wrapper.nativeElement.getBoundingClientRect();
    const end = this.nodes[ROPE_SEGMENTS];
    const endX = rect.left + this.anchor.x + end.x;
    const endY = rect.top + this.anchor.y + end.y;
    this.grabOffset = { x: event.clientX - endX, y: event.clientY - endY };
    this.isDragging = true;
    this.dragTarget = { x: end.x, y: end.y };
    this.pointerSamples.length = 0;
    this.pointerSamples.push({ x: event.clientX, y: event.clientY, time: performance.now() });
    this.card.style.cursor = 'grabbing';
    event.preventDefault();
  }

  private onPointerMove(event: PointerEvent): void {
    if (!this.isDragging) {
      return;
    }
    const rect = this.wrapper.nativeElement.getBoundingClientRect();
    const end = this.nodes[ROPE_SEGMENTS];
    const targetX = event.clientX - this.grabOffset.x - rect.left - this.anchor.x;
    const targetY = event.clientY - this.grabOffset.y - rect.top - this.anchor.y;

    end.velocityX = clamp((targetX - end.x) / 0.016, -6000, 6000);
    end.velocityY = clamp((targetY - end.y) / 0.016, -6000, 6000);
    end.previousX = end.x;
    end.previousY = end.y;
    end.x = targetX;
    end.y = targetY;
    this.dragTarget = { x: targetX, y: targetY };

    this.pointerSamples.push({ x: event.clientX, y: event.clientY, time: performance.now() });
    if (this.pointerSamples.length > 10) {
      this.pointerSamples.shift();
    }
  }

  private endDrag(): void {
    if (!this.isDragging) {
      return;
    }
    this.isDragging = false;
    this.dragTarget = null;
    this.card.style.cursor = 'grab';

    const now = performance.now();
    const recent = this.pointerSamples.filter((sample) => now - sample.time <= POINTER_WINDOW_MS);
    const first = recent[0];
    const last = recent[recent.length - 1];
    if (recent.length >= 2 && first && last && now - last.time <= POINTER_MAX_AGE_MS) {
      const elapsed = Math.max(1, last.time - first.time);
      const velocityX = (last.x - first.x) / elapsed;
      const velocityY = (last.y - first.y) / elapsed;
      const end = this.nodes[ROPE_SEGMENTS];
      end.velocityX = clamp(velocityX * 1000, -5000, 5000);
      end.velocityY = clamp(velocityY * 1000, -5000, 5000);
      end.previousX = end.x - end.velocityX * 0.016;
      end.previousY = end.y - end.velocityY * 0.016;

      const flungDown = velocityY >= FLIP_FLING_SPEED && velocityY > 1.3 * Math.abs(velocityX);
      if (!this.prefersReducedMotion && (flungDown || this.pull > FLIP_PULL_DISTANCE) && !this.flipTurnStartedAt) {
        this.flipTurnStartedAt = now;
      }
    }
    this.pointerSamples.length = 0;
  }

  private frame(time: number): void {
    const elapsed = Math.min(MAX_STEP_S, Math.max(0, (time - this.lastFrameTime) / 1000));
    this.lastFrameTime = time;

    if (!this.prefersReducedMotion) {
      this.simulate(elapsed, time / 1000);
    }
    this.render();
    this.animationFrameId = requestAnimationFrame((next) => this.frame(next));
  }

  private simulate(dt: number, seconds: number): void {
    if (dt <= 0) {
      return;
    }
    const breeze =
      this.isDragging ? 0 : Math.sin((seconds * Math.PI * 2) / BREEZE_PERIOD_S) * BREEZE_ACCELERATION;
    this.integrate(dt, breeze);
    this.solveRope();

    const end = this.nodes[ROPE_SEGMENTS];
    if (this.isDragging && this.dragTarget && end) {
      // A firm grip, not a weld: the card trails the pointer and keeps momentum.
      const previousX = end.x;
      const previousY = end.y;
      end.x += (this.dragTarget.x - end.x) * 0.42;
      end.y += (this.dragTarget.y - end.y) * 0.42;
      end.previousX = previousX;
      end.previousY = previousY;
    }

    const before = this.nodes[ROPE_SEGMENTS - 1];
    const directionX = end.x - before.x;
    const directionY = end.y - before.y;
    const targetAngle = (Math.atan2(directionX, directionY) * 180) / Math.PI;
    const difference = wrapDegrees(targetAngle - this.angle);
    this.omega += (CARD_ANGLE_STIFFNESS * difference - CARD_ANGLE_DAMPING * this.omega) * dt;
    this.angle = clamp(this.angle + this.omega * dt, -CARD_MAX_ANGLE, CARD_MAX_ANGLE);

    const targetTwist = clamp(-end.velocityX * TWIST_PER_VELOCITY, -TWIST_MAX, TWIST_MAX);
    this.twist += (targetTwist - this.twist) * Math.min(1, dt * 8);

    this.pull = Math.max(0, end.y - this.strapLength);
  }

  /** Verlet integration: stable at any frame rate and easy to constrain. */
  private integrate(dt: number, breeze: number): void {
    const damping = Math.exp(-AIR_DRAG * dt);
    const stepSquared = dt * dt;

    for (let index = 1; index <= ROPE_SEGMENTS; index += 1) {
      const node = this.nodes[index];
      if (!node) {
        continue;
      }
      if (this.isDragging && index === ROPE_SEGMENTS) {
        continue;
      }
      const velocityX = (node.x - node.previousX) * damping;
      const velocityY = (node.y - node.previousY) * damping;
      node.previousX = node.x;
      node.previousY = node.y;
      node.x += velocityX + breeze * stepSquared;
      node.y += velocityY + GRAVITY * stepSquared;
    }

    for (let index = 1; index <= ROPE_SEGMENTS; index += 1) {
      const node = this.nodes[index];
      if (!node) {
        continue;
      }
      node.velocityX = (node.x - node.previousX) / dt;
      node.velocityY = (node.y - node.previousY) / dt;
    }
  }

  /** Keeps every segment at its rest length, which is what makes the ribbon bend. */
  private solveRope(): void {
    const rest = this.segmentRest;
    for (let pass = 0; pass < CONSTRAINT_PASSES; pass += 1) {
      for (let index = 0; index < ROPE_SEGMENTS; index += 1) {
        const head = this.nodes[index];
        const tail = this.nodes[index + 1];
        if (!head || !tail) {
          continue;
        }
        const deltaX = tail.x - head.x;
        const deltaY = tail.y - head.y;
        const distance = Math.hypot(deltaX, deltaY);
        if (distance < 0.0001) {
          continue;
        }
        const correction = ((distance - rest) / distance) * CONSTRAINT_STIFFNESS;
        const shiftX = deltaX * correction;
        const shiftY = deltaY * correction;

        if (index === 0) {
          tail.x -= shiftX;
          tail.y -= shiftY;
        } else {
          head.x += shiftX * 0.5;
          head.y += shiftY * 0.5;
          tail.x -= shiftX * 0.5;
          tail.y -= shiftY * 0.5;
        }
      }
    }

    // A hard stop keeps a wild fling from throwing the badge out of the page.
    const end = this.nodes[ROPE_SEGMENTS];
    if (!end) {
      return;
    }
    const reach = this.strapLength * 2.4;
    if (Math.hypot(end.x, end.y) > reach) {
      const scale = reach / Math.hypot(end.x, end.y);
      end.x *= scale;
      end.y *= scale;
      end.previousX = end.x;
      end.previousY = end.y;
    }
  }

  private render(): void {
    const end = this.nodes[ROPE_SEGMENTS];
    if (!end) {
      return;
    }

    this.drawRibbon();

    this.rig.style.transform = `translate(${end.x.toFixed(2)}px, ${(end.y - this.strapLength).toFixed(2)}px) rotate(${this.angle.toFixed(3)}deg)`;

    if (this.flipTurnStartedAt) {
      const progress = Math.min(1, (performance.now() - this.flipTurnStartedAt) / FLIP_TURN_MS);
      const eased =
        progress < 0.5 ? 4 * progress * progress * progress : 1 - Math.pow(-2 * progress + 2, 3) / 2;
      this.flipExtra = 360 * eased;
      if (progress >= 1) {
        this.flipTurnStartedAt = 0;
        this.flipExtra = 0;
      }
    }

    const tilt = clamp(this.pull * 0.3, -22, 22);
    const flip = tilt + this.flipExtra;
    const normalizedFlip = ((flip % 360) + 360) % 360;
    const showBack = normalizedFlip > 90 && normalizedFlip < 270;
    if (showBack !== this.lastShowBack) {
      this.card.classList.toggle('show-back', showBack);
      this.lastShowBack = showBack;
    }
    this.card.style.transform = `perspective(900px) rotateY(${(flip + this.twist).toFixed(2)}deg)`;
  }

  /** Puts the printed monogram on the strap, turned to the strap's direction. */
  private placeLogo(points: Point[], distance: number): void {
    if (!this.ribbonLogo || points.length < 2) {
      return;
    }
    let travelled = 0;
    for (let index = 1; index < points.length; index += 1) {
      const from = points[index - 1]!;
      const to = points[index]!;
      const segment = Math.hypot(to.x - from.x, to.y - from.y);
      if (travelled + segment >= distance) {
        const ratio = segment === 0 ? 0 : (distance - travelled) / segment;
        const x = from.x + (to.x - from.x) * ratio;
        const y = from.y + (to.y - from.y) * ratio;
        const angle = (Math.atan2(to.y - from.y, to.x - from.x) * 180) / Math.PI - 90;
        this.ribbonLogo.setAttribute('transform', `translate(${x.toFixed(2)} ${y.toFixed(2)}) rotate(${angle.toFixed(2)})`);
        return;
      }
      travelled += segment;
    }
  }

  private drawRibbon(): void {
    const points: Point[] = [{ x: 0, y: 0 }, ...this.nodes.slice(1)];
    const smooth = resample(points, RIBBON_SAMPLES_PER_SEGMENT);
    const left: Point[] = [];
    const right: Point[] = [];

    for (let index = 0; index < smooth.length; index += 1) {
      const current = smooth[index]!;
      const previous = smooth[Math.max(0, index - 1)]!;
      const next = smooth[Math.min(smooth.length - 1, index + 1)]!;
      let tangentX = next.x - previous.x;
      let tangentY = next.y - previous.y;
      const length = Math.hypot(tangentX, tangentY) || 1;
      tangentX /= length;
      tangentY /= length;
      const normalX = -tangentY;
      const normalY = tangentX;
      left.push({ x: current.x + normalX * RIBBON_HALF_WIDTH, y: current.y + normalY * RIBBON_HALF_WIDTH });
      right.push({ x: current.x - normalX * RIBBON_HALF_WIDTH, y: current.y - normalY * RIBBON_HALF_WIDTH });
    }

    const outline = [
      `M ${format(left[0]!)}`,
      ...left.slice(1).map((point) => `L ${format(point)}`),
      ...right
        .slice()
        .reverse()
        .map((point) => `L ${format(point)}`),
      'Z',
    ].join(' ');
    this.ribbonBody.setAttribute('d', outline);
    this.ribbonShade.setAttribute('d', outline);
    this.ribbonWeave.setAttribute('d', outline);

    this.placeLogo(smooth, 56);

    const inner = RIBBON_HALF_WIDTH - RIBBON_STITCH_INSET;
    this.ribbonCenterline.setAttribute('d', polyline(smooth, 0));
    this.stitchLeft.setAttribute('d', polyline(smooth, inner));
    this.stitchRight.setAttribute('d', polyline(smooth, -inner));
  }
}

const format = (point: Point): string => `${point.x.toFixed(2)} ${point.y.toFixed(2)}`;

/** Catmull-Rom resampling, so the drawn ribbon curves instead of kinking. */
function resample(points: Point[], samplesPerSegment: number): Point[] {
  if (points.length < 2) {
    return points;
  }
  const result: Point[] = [];
  for (let index = 0; index < points.length - 1; index += 1) {
    const p0 = points[Math.max(0, index - 1)]!;
    const p1 = points[index]!;
    const p2 = points[index + 1]!;
    const p3 = points[Math.min(points.length - 1, index + 2)]!;
    for (let sample = 0; sample < samplesPerSegment; sample += 1) {
      const t = sample / samplesPerSegment;
      const t2 = t * t;
      const t3 = t2 * t;
      result.push({
        x:
          0.5 *
          (2 * p1.x + (-p0.x + p2.x) * t + (2 * p0.x - 5 * p1.x + 4 * p2.x - p3.x) * t2 + (-p0.x + 3 * p1.x - 3 * p2.x + p3.x) * t3),
        y:
          0.5 *
          (2 * p1.y + (-p0.y + p2.y) * t + (2 * p0.y - 5 * p1.y + 4 * p2.y - p3.y) * t2 + (-p0.y + 3 * p1.y - 3 * p2.y + p3.y) * t3),
      });
    }
  }
  result.push(points[points.length - 1]!);
  return result;
}

function polyline(points: Point[], offset: number): string {
  const parts: string[] = [];
  for (let index = 0; index < points.length; index += 1) {
    const current = points[index]!;
    const previous = points[Math.max(0, index - 1)]!;
    const next = points[Math.min(points.length - 1, index + 1)]!;
    let tangentX = next.x - previous.x;
    let tangentY = next.y - previous.y;
    const length = Math.hypot(tangentX, tangentY) || 1;
    tangentX /= length;
    tangentY /= length;
    const point = { x: current.x - tangentY * offset, y: current.y + tangentX * offset };
    parts.push(`${index === 0 ? 'M' : 'L'} ${format(point)}`);
  }
  return parts.join(' ');
}
