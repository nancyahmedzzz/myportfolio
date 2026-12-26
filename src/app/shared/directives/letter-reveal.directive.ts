import {
  AfterViewInit,
  Directive,
  ElementRef,
  OnDestroy,
  inject,
} from '@angular/core';
import { DOCUMENT } from '@angular/common';

/**
 * Splits a display word into one span per letter so the letters can arrive
 * individually, from alternating sides, and settle into exactly the positions
 * the word occupies today.
 *
 * Each letter also carries the slice of the word's gradient that falls under
 * it (measured at runtime), so the fill and the shimmer are unchanged once the
 * entrance is over. The word itself keeps its own styles as a fallback: if this
 * directive never runs, the word renders exactly as it always has.
 */
@Directive({ selector: '[appLetterReveal]' })
export class LetterRevealDirective implements AfterViewInit, OnDestroy {
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly document = inject(DOCUMENT);

  private letters: HTMLElement[] = [];
  private resizeFrame = 0;
  private readonly cleanups: (() => void)[] = [];

  ngAfterViewInit(): void {
    const el = this.host.nativeElement;
    const word = (el.textContent ?? '').trim();
    if (!word) {
      return;
    }

    el.textContent = '';
    Array.from(word).forEach((character, index) => {
      const letter = this.document.createElement('span');
      letter.className = 'hero-letter';
      letter.textContent = character;
      letter.style.setProperty('--i', `${index}`);
      letter.style.setProperty('--dir', index % 2 === 0 ? '-1' : '1');
      el.appendChild(letter);
      this.letters.push(letter);
    });

    // Measure before the entrance is switched on, then reveal.
    this.measure();
    el.classList.add('is-split');
    el.classList.add('is-revealing');

    const onResize = (): void => {
      cancelAnimationFrame(this.resizeFrame);
      this.resizeFrame = requestAnimationFrame(() => this.measure());
    };
    window.addEventListener('resize', onResize);
    this.cleanups.push(() => window.removeEventListener('resize', onResize));

    const fonts = this.document.fonts;
    if (fonts?.ready) {
      fonts.ready.then(() => this.measure()).catch(() => undefined);
    }
  }

  ngOnDestroy(): void {
    cancelAnimationFrame(this.resizeFrame);
    for (const cleanup of this.cleanups) {
      cleanup();
    }
  }

  /**
   * offsetLeft/offsetWidth report layout, not the animated transform, so the
   * letters can be measured while they are still flying in.
   */
  private measure(): void {
    const el = this.host.nativeElement;
    const boxLeft = el.offsetLeft;
    const boxWidth = el.offsetWidth;
    if (!boxWidth || !this.letters.length) {
      return;
    }
    el.style.setProperty('--box-w', `${boxWidth}`);
    for (const letter of this.letters) {
      letter.style.setProperty('--dx', `${letter.offsetLeft - boxLeft}`);
    }
  }
}
