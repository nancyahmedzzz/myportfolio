import { ChangeDetectionStrategy, Component, OnDestroy, signal } from '@angular/core';
import { TranslateAriaDirective } from '../../shared/directives/translate.directive';

const VISIBLE_AFTER_PX = 300;

@Component({
  selector: 'app-scroll-top',
  imports: [TranslateAriaDirective],
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <button
      class="scroll-top"
      id="scrollTop"
      [class.is-visible]="isVisible()"
      [appTranslateAria]="'scroll_top_aria'"
      aria-label="Scroll to top"
      (click)="scrollToTop()"
    >
      <i class="fa-solid fa-arrow-up"></i>
    </button>
  `,
})
export class ScrollTopComponent implements OnDestroy {
  protected readonly isVisible = signal(false);

  constructor() {
    window.addEventListener('scroll', this.onScroll, { passive: true });
    this.onScroll();
  }

  ngOnDestroy(): void {
    window.removeEventListener('scroll', this.onScroll);
  }

  protected scrollToTop(): void {
    window.scrollTo({ top: 0, behavior: 'smooth' });
  }

  private readonly onScroll = (): void => {
    this.isVisible.set(window.scrollY > VISIBLE_AFTER_PX);
  };
}
