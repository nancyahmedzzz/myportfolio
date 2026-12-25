import { Injectable } from '@angular/core';

const REVEAL_SELECTOR = '.reveal, .reveal-stagger, .reveal-anim, .reveal-left, .reveal-right';
const OBSERVER_OPTIONS: IntersectionObserverInit = {
  threshold: 0.05,
  rootMargin: '0px 0px -20px 0px',
};

/** Adds the `in` class to scroll-reveal elements as they enter the viewport. */
@Injectable({ providedIn: 'root' })
export class RevealService {
  private observer?: IntersectionObserver;

  /** Reveals everything already inside the viewport (plus a margin) and observes the rest. */
  observe(root: ParentNode): void {
    if (typeof IntersectionObserver === 'undefined') {
      return;
    }
    this.observer?.disconnect();
    this.observer = new IntersectionObserver((entries) => {
      for (const entry of entries) {
        if (entry.isIntersecting) {
          entry.target.classList.add('in');
        }
      }
    }, OBSERVER_OPTIONS);

    for (const element of root.querySelectorAll(REVEAL_SELECTOR)) {
      if (element.getBoundingClientRect().top < window.innerHeight) {
        element.classList.add('in');
      }
      this.observer.observe(element);
    }
  }

  /** First-paint pass: reveal anything near the top of the page immediately. */
  revealAboveTheFold(root: ParentNode, margin = 0): void {
    for (const element of root.querySelectorAll(REVEAL_SELECTOR)) {
      if (element.getBoundingClientRect().top < window.innerHeight + margin) {
        element.classList.add('in');
      }
    }
  }
}
