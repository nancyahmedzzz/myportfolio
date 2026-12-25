import { ChangeDetectionStrategy, Component, OnDestroy, signal } from '@angular/core';
import { TranslateDirective } from '../../shared/directives/translate.directive';

const SECTION_IDS = ['home', 'about', 'experience', 'work', 'services', 'contact'] as const;
const SCROLL_OFFSET = 220;

/** Floating pill navigation that highlights the section currently in view. */
@Component({
  selector: 'app-site-nav',
  imports: [TranslateDirective],
  templateUrl: './site-nav.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SiteNavComponent implements OnDestroy {
  protected readonly activeSection = signal<string>('home');

  constructor() {
    window.addEventListener('scroll', this.onScroll, { passive: true });
    this.onScroll();
  }

  ngOnDestroy(): void {
    window.removeEventListener('scroll', this.onScroll);
  }

  private readonly onScroll = (): void => {
    const scrollPosition = window.scrollY + SCROLL_OFFSET;
    let currentSection = '';
    for (const id of SECTION_IDS) {
      const section = document.getElementById(id);
      if (section && section.offsetTop <= scrollPosition) {
        currentSection = id;
      }
    }
    if (currentSection) {
      this.activeSection.set(currentSection);
    }
  };
}
