import { ChangeDetectionStrategy, Component, OnDestroy, computed, inject, signal } from '@angular/core';
import { DOCUMENT } from '@angular/common';
import { LanguageService } from '../../core/services/language.service';
import { ThemeService } from '../../core/services/theme.service';
import { ToastService } from '../../core/services/toast.service';
import { Lang } from '../../core/models/portfolio.models';

interface LanguageOption {
  readonly code: Lang;
  readonly label: string;
}

/** Language menu and dark/light switch in the top-right corner. */
@Component({
  selector: 'app-top-controls',
  templateUrl: './top-controls.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TopControlsComponent implements OnDestroy {
  protected readonly language = inject(LanguageService);
  protected readonly theme = inject(ThemeService);
  private readonly toast = inject(ToastService);
  private readonly document = inject(DOCUMENT);

  protected readonly languages: readonly LanguageOption[] = [
    { code: 'ar', label: 'العربية' },
    { code: 'en', label: 'English' },
    { code: 'de', label: 'Deutsch' },
  ];

  protected readonly menuOpen = signal(false);

  protected readonly themeLabel = computed(() =>
    this.theme.isLight()
      ? (this.language.translate('theme_switch_dark') ?? 'Switch to dark theme')
      : (this.language.translate('theme_switch_light') ?? 'Switch to light theme'),
  );

  constructor() {
    this.document.addEventListener('click', this.onDocumentClick);
    this.document.addEventListener('keydown', this.onKeydown);
  }

  ngOnDestroy(): void {
    this.document.removeEventListener('click', this.onDocumentClick);
    this.document.removeEventListener('keydown', this.onKeydown);
  }

  protected toggleMenu(event: MouseEvent): void {
    event.stopPropagation();
    this.menuOpen.update((open) => !open);
  }

  protected selectLanguage(code: Lang): void {
    this.language.set(code);
    this.menuOpen.set(false);
    this.toast.show(
      this.language.translate('toast_lang_switched') ?? 'Switched to English 🌐',
    );
  }

  protected toggleTheme(): void {
    this.theme.toggle();
  }

  private readonly onDocumentClick = (event: Event): void => {
    if (!this.menuOpen()) {
      return;
    }
    const target = event.target as HTMLElement | null;
    if (target?.closest('#langMenu, #langCtrlBtn')) {
      return;
    }
    this.menuOpen.set(false);
  };

  private readonly onKeydown = (event: KeyboardEvent): void => {
    if (event.key === 'Escape' && this.menuOpen()) {
      this.menuOpen.set(false);
      this.document.getElementById('langCtrlBtn')?.focus();
    }
  };
}
