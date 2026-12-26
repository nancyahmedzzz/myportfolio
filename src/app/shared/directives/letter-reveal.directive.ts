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
 * Two things have to survive the split:
 *  - the layout. Separate inline-blocks lose the font's kerning pairs, so each
 *    letter's resting position is measured against the unsplit word and
 *    corrected with a margin.
 *  - the fill. Each letter carries the slice of the word's gradient that falls
 *    under it, so the gradient and the shimmer look unchanged.
 *
 * The word keeps its own styles as a fallback: if this directive never runs,
 * it renders exactly as it always has.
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

    // Measure once the display face is actually in use, so the letters and the
    // gradient slices are not measured against a fallback font.
    this.whenFontsSettle().then(() => this.reveal(el, word));

    const onResize = (): void => {
      cancelAnimationFrame(this.resizeFrame);
      this.resizeFrame = requestAnimationFrame(() => this.measureFill());
    };
    window.addEventListener('resize', onResize);
    this.cleanups.push(() => window.removeEventListener('resize', onResize));
  }

  ngOnDestroy(): void {
    cancelAnimationFrame(this.resizeFrame);
    for (const cleanup of this.cleanups) {
      cleanup();
    }
  }

  private whenFontsSettle(): Promise<void> {
    const fonts = this.document.fonts;
    if (!fonts?.ready) {
      return Promise.resolve();
    }
    const timeout = new Promise<void>((resolve) => setTimeout(resolve, 400));
    return Promise.race([fonts.ready.then(() => undefined), timeout]).catch(
      () => undefined,
    );
  }

  private reveal(el: HTMLElement, word: string): void {
    const restingLefts = this.measureText(el);

    // Direction is per word, not per letter: one word arrives from the left,
    // the other from the right.
    const from = el.getAttribute('appLetterReveal');
    el.style.setProperty('--dir', from === 'right' ? '1' : '-1');

    el.textContent = '';
    Array.from(word).forEach((character, index) => {
      const letter = this.document.createElement('span');
      letter.className = 'hero-letter';
      letter.textContent = character;
      letter.style.setProperty('--i', `${index}`);
      el.appendChild(letter);
      this.letters.push(letter);
    });

    // The letters only become inline-blocks once the word is marked split, and
    // that is what costs the font's kerning. So switch the split on first, then
    // put every letter back where the unsplit word had it, then measure the
    // gradient slices from those corrected positions.
    el.classList.add('is-split');
    let carried = 0;
    this.letters.forEach((letter, index) => {
      const target = restingLefts[index];
      if (target === undefined) {
        return;
      }
      // Read the word's edge each time: centring moves it as letters shift.
      const current =
        letter.getBoundingClientRect().left - el.getBoundingClientRect().left;
      const shift = target - current;
      const margin = shift - carried;
      carried = shift;
      if (Math.abs(margin) > 0.05) {
        letter.style.marginLeft = `${margin.toFixed(2)}px`;
      }
    });

    this.measureFill();
    el.classList.add('is-revealing');
  }

  /** Left edge of every character of the plain, unsplit word. */
  private measureText(el: HTMLElement): number[] {
    const node = el.firstChild;
    const box = el.getBoundingClientRect();
    if (!node || node.nodeType !== Node.TEXT_NODE) {
      return [];
    }
    const text = node.textContent ?? '';
    const lefts: number[] = [];
    for (let index = 0; index < text.length; index += 1) {
      const range = this.document.createRange();
      range.setStart(node, index);
      range.setEnd(node, index + 1);
      lefts.push(range.getBoundingClientRect().left - box.left);
    }
    return lefts;
  }

  /**
   * offsetLeft/offsetWidth report layout, not the animated transform, so this
   * stays correct while the letters are flying in.
   */
  private measureFill(): void {
    const el = this.host.nativeElement;
    const boxLeft = el.offsetLeft;
    const boxWidth = el.offsetWidth;
    if (!boxWidth || !this.letters.length) {
      return;
    }
    el.style.setProperty('--box-w', `${boxWidth}`);
    for (const letter of this.letters) {
      // A transformed element is its descendants' offset parent, so their
      // offsetLeft is already relative to the word.
      const dx =
        letter.offsetParent === el ? letter.offsetLeft : letter.offsetLeft - boxLeft;
      letter.style.setProperty('--dx', `${dx}`);
    }
  }
}
