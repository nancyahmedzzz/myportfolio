import { ChangeDetectionStrategy, Component, OnDestroy, computed, inject } from '@angular/core';
import { DOCUMENT } from '@angular/common';
import { LanguageService } from '../../core/services/language.service';
import { ProjectModalService } from '../../core/services/project-modal.service';
import { TranslateAriaDirective, TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

/** Full project details dialog opened from the centre carousel card. */
@Component({
  selector: 'app-project-modal',
  imports: [TranslateDirective, TranslateHtmlDirective, TranslateAriaDirective],
  templateUrl: './project-modal.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ProjectModalComponent implements OnDestroy {
  private readonly document = inject(DOCUMENT);
  private readonly language = inject(LanguageService);
  private readonly projectModal = inject(ProjectModalService);

  protected readonly project = this.projectModal.project;

  private readonly translation = computed(() => {
    const project = this.project();
    return project?.i18n?.[this.language.lang()];
  });

  protected readonly category = computed(() => {
    const project = this.project();
    if (!project) {
      return '';
    }
    return this.translation()?.category ?? project.category;
  });

  protected readonly description = computed(() => {
    const project = this.project();
    if (!project) {
      return '';
    }
    const translation = this.translation();
    return translation?.fullDescription ?? translation?.desc ?? project.fullDescription;
  });

  protected readonly features = computed<readonly string[]>(() => {
    const project = this.project();
    if (!project) {
      return [];
    }
    return this.translation()?.features ?? project.features;
  });

  protected readonly tags = computed<readonly string[]>(() => {
    const project = this.project();
    if (!project) {
      return [];
    }
    return this.translation()?.tags ?? project.tags;
  });

  constructor() {
    this.document.addEventListener('keydown', this.onKeydown);
  }

  ngOnDestroy(): void {
    this.document.removeEventListener('keydown', this.onKeydown);
  }

  protected close(): void {
    this.projectModal.close();
  }

  protected onBackdropClick(event: MouseEvent): void {
    if (event.target === event.currentTarget) {
      this.close();
    }
  }

  private readonly onKeydown = (event: KeyboardEvent): void => {
    if (event.key === 'Escape' && this.project()) {
      this.close();
    }
  };
}
