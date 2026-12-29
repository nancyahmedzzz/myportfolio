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
  /** True only for the first paint of a session: the mark starts centred, then settles. */
  protected readonly brandIntro = signal(false);

  constructor() {
    window.addEventListener('scroll', this.onScroll, { passive: true });
    this.onScroll();
    this.startBrandIntro();
  }

  /** The mark appears on its own in the middle, then settles into the top-left with the name.
   *  Once per session, and never for reduced motion. */
  private startBrandIntro(): void {
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    let seen = true;
    try {
      seen = sessionStorage.getItem('brandIntroSeen') === '1';
    } catch {
      seen = true;
    }
    if (seen || reduced) {
      return;
    }
    this.brandIntro.set(true);
    try {
      sessionStorage.setItem('brandIntroSeen', '1');
    } catch {
      /* private mode: the intro simply plays again next load */
    }
    setTimeout(() => this.brandIntro.set(false), 260);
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
