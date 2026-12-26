import {
  AfterViewInit,
  Directive,
  ElementRef,
  OnDestroy,
  Renderer2,
  inject,
} from '@angular/core';

/**
 * Cursor-tracking border light for cards.
 *
 * Two values are published as CSS custom properties on the host while the
 * pointer moves over it:
 *   --glow-edge  how close the pointer is to the card's edge, 0 (centre) to 1
 *   --glow-angle direction from the card's centre to the pointer, in degrees
 *   --glow-x/y   pointer position inside the card, in pixels
 * The stylesheet turns those into a lit rim that travels around the card.
 * Nothing is drawn until the pointer enters, so a card at rest is unchanged.
 */
@Directive({ selector: '[appGlowCard]', host: { class: 'glow-card' } })
export class GlowCardDirective implements AfterViewInit, OnDestroy {
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly renderer = inject(Renderer2);

  private ring!: HTMLElement;
  private bloom!: HTMLElement;
  private frameId = 0;
  private pendingEdge = 0;
  private pendingAngle = 0;
  private pendingX = 0;
  private pendingY = 0;
  private dirty = false;
  private readonly cleanups: (() => void)[] = [];

  ngAfterViewInit(): void {
    const card = this.host.nativeElement;
    if (getComputedStyle(card).position === 'static') {
      this.renderer.setStyle(card, 'position', 'relative');
    }
    this.bloom = this.createLayer('glow-card__bloom');
    this.ring = this.createLayer('glow-card__ring');
    this.renderer.appendChild(card, this.bloom);
    this.renderer.appendChild(card, this.ring);

    this.listen(card, 'pointermove', (event) => this.onPointerMove(event as PointerEvent));
    this.listen(card, 'pointerleave', () => this.onPointerLeave());
  }

  ngOnDestroy(): void {
    cancelAnimationFrame(this.frameId);
    for (const cleanup of this.cleanups) {
      cleanup();
    }
  }

  private createLayer(className: string): HTMLElement {
    const layer = this.renderer.createElement('span') as HTMLElement;
    this.renderer.addClass(layer, className);
    this.renderer.setAttribute(layer, 'aria-hidden', 'true');
    return layer;
  }

  private listen(target: EventTarget, type: string, handler: (event: Event) => void): void {
    target.addEventListener(type, handler);
    this.cleanups.push(() => target.removeEventListener(type, handler));
  }

  private onPointerMove(event: PointerEvent): void {
    if (event.pointerType === 'touch') {
      return;
    }
    const rect = this.host.nativeElement.getBoundingClientRect();
    if (!rect.width || !rect.height) {
      return;
    }
    const offsetX = event.clientX - rect.left - rect.width / 2;
    const offsetY = event.clientY - rect.top - rect.height / 2;
    const edge = Math.min(1, Math.max(Math.abs(offsetX) / (rect.width / 2), Math.abs(offsetY) / (rect.height / 2)));
    const angle = (Math.atan2(offsetY, offsetX) * 180) / Math.PI;

    this.pendingEdge = edge;
    this.pendingAngle = angle;
    this.pendingX = event.clientX - rect.left;
    this.pendingY = event.clientY - rect.top;
    this.scheduleWrite();
  }

  private onPointerLeave(): void {
    this.pendingEdge = 0;
    this.scheduleWrite();
  }

  private scheduleWrite(): void {
    if (this.dirty) {
      return;
    }
    this.dirty = true;
    this.frameId = requestAnimationFrame(() => {
      this.dirty = false;
      const style = this.host.nativeElement.style;
      style.setProperty('--glow-edge', this.pendingEdge.toFixed(3));
      style.setProperty('--glow-angle', `${this.pendingAngle.toFixed(2)}deg`);
      style.setProperty('--glow-x', `${this.pendingX.toFixed(1)}px`);
      style.setProperty('--glow-y', `${this.pendingY.toFixed(1)}px`);
    });
  }
}
