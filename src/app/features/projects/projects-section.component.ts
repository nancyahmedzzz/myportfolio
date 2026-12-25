import {
  AfterViewInit,
  ChangeDetectionStrategy,
  Component,
  ElementRef,
  OnDestroy,
  computed,
  inject,
  signal,
  viewChild,
} from '@angular/core';
import { PROFILE } from '../../core/data/profile';
import { LanguageService } from '../../core/services/language.service';
import { ProjectModalService } from '../../core/services/project-modal.service';
import { Project } from '../../core/models/portfolio.models';
import { GlowCardDirective } from '../../shared/directives/glow-card.directive';
import { TranslateAriaDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

const SWIPE_THRESHOLD_PX = 45;
const DRAG_THRESHOLD_PX = 60;

/** 3D coverflow carousel over the project list. */
@Component({
  selector: 'app-projects-section',
  imports: [GlowCardDirective, TranslateAriaDirective, TranslateHtmlDirective],
  templateUrl: './projects-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ProjectsSectionComponent implements AfterViewInit, OnDestroy {
  private readonly language = inject(LanguageService);
  private readonly projectModal = inject(ProjectModalService);
  private readonly showcase = viewChild<ElementRef<HTMLElement>>('showcase');

  protected readonly projects = PROFILE.projects;
  protected readonly total = this.projects.length;
  protected readonly totalLabel = String(this.total).padStart(2, '0');
  protected readonly index = signal(0);
  protected readonly currentLabel = computed(() => String(this.index() + 1).padStart(2, '0'));
  protected readonly detailsLabel = computed(
    () => this.language.translate('proj_card_details') ?? 'Details',
  );

  private touchStartX = 0;
  private dragStartX = 0;
  private isDragging = false;

  ngAfterViewInit(): void {
    window.addEventListener('keydown', this.onKeydown);
    const showcase = this.showcase()?.nativeElement;
    showcase?.addEventListener('touchstart', this.onTouchStart, { passive: true });
    showcase?.addEventListener('touchend', this.onTouchEnd, { passive: true });
    showcase?.addEventListener('mousedown', this.onMouseDown);
    window.addEventListener('mouseup', this.onMouseUp);
  }

  ngOnDestroy(): void {
    window.removeEventListener('keydown', this.onKeydown);
    window.removeEventListener('mouseup', this.onMouseUp);
    const showcase = this.showcase()?.nativeElement;
    showcase?.removeEventListener('touchstart', this.onTouchStart);
    showcase?.removeEventListener('touchend', this.onTouchEnd);
    showcase?.removeEventListener('mousedown', this.onMouseDown);
  }

  protected cardClass(position: number): string {
    const difference = this.circularDistance(position);
    const state =
      difference === 0
        ? 'is-active'
        : difference === -1
          ? 'is-prev'
          : difference === 1
            ? 'is-next'
            : difference === -2
              ? 'is-far-prev'
              : difference === 2
                ? 'is-far-next'
                : 'is-hidden';
    return `proj-card ${state}`;
  }

  protected onCardClick(position: number): void {
    if (position !== this.index()) {
      this.goTo(position);
      return;
    }
    this.openDetails(this.projects[position]);
  }

  protected goTo(position: number): void {
    this.index.set(((position % this.total) + this.total) % this.total);
  }

  protected next(): void {
    this.goTo(this.index() + 1);
  }

  protected prev(): void {
    this.goTo(this.index() - 1);
  }

  private openDetails(project: Project | undefined): void {
    if (project) {
      this.projectModal.open(project);
    }
  }

  private circularDistance(position: number): number {
    let difference = position - this.index();
    if (difference > this.total / 2) {
      difference -= this.total;
    }
    if (difference < -this.total / 2) {
      difference += this.total;
    }
    return difference;
  }

  private readonly onKeydown = (event: KeyboardEvent): void => {
    if (this.projectModal.project()) {
      return;
    }
    const target = event.target as HTMLElement | null;
    if (target && (target.tagName === 'INPUT' || target.tagName === 'TEXTAREA')) {
      return;
    }
    if (event.key === 'ArrowLeft') {
      this.prev();
    } else if (event.key === 'ArrowRight') {
      this.next();
    }
  };

  private readonly onTouchStart = (event: TouchEvent): void => {
    this.touchStartX = event.changedTouches[0]?.screenX ?? 0;
  };

  private readonly onTouchEnd = (event: TouchEvent): void => {
    const difference = (event.changedTouches[0]?.screenX ?? 0) - this.touchStartX;
    if (Math.abs(difference) > SWIPE_THRESHOLD_PX) {
      if (difference < 0) {
        this.next();
      } else {
        this.prev();
      }
    }
  };

  private readonly onMouseDown = (event: MouseEvent): void => {
    const target = event.target as HTMLElement | null;
    if (target?.closest('button') || target?.closest('a')) {
      return;
    }
    this.isDragging = true;
    this.dragStartX = event.clientX;
  };

  private readonly onMouseUp = (event: MouseEvent): void => {
    if (!this.isDragging) {
      return;
    }
    this.isDragging = false;
    const difference = event.clientX - this.dragStartX;
    if (Math.abs(difference) > DRAG_THRESHOLD_PX) {
      if (difference < 0) {
        this.next();
      } else {
        this.prev();
      }
    }
  };
}
