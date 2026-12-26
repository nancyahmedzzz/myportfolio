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
import {
  TranslateAriaDirective,
  TranslateDirective,
  TranslateHtmlDirective,
} from '../../shared/directives/translate.directive';

const SWIPE_THRESHOLD_PX = 45;
const WHEEL_THRESHOLD_PX = 24;
const WHEEL_COOLDOWN_MS = 520;

/**
 * Selected-work slider: one project large, the next one peeking in from the
 * right edge, driven by the arrow buttons, the dash row, a horizontal trackpad
 * swipe, a touch swipe or the keyboard arrows.
 */
@Component({
  selector: 'app-projects-section',
  imports: [TranslateDirective, TranslateHtmlDirective, TranslateAriaDirective],
  templateUrl: './projects-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ProjectsSectionComponent implements AfterViewInit, OnDestroy {
  private readonly language = inject(LanguageService);
  private readonly projectModal = inject(ProjectModalService);
  private readonly viewport = viewChild<ElementRef<HTMLElement>>('viewport');

  protected readonly projects = PROFILE.projects;
  protected readonly total = this.projects.length;
  protected readonly totalLabel = String(this.total).padStart(2, '0');
  protected readonly index = signal(0);
  protected readonly currentLabel = computed(() => this.label(this.index()));

  private touchStartX = 0;
  private wheelLockUntil = 0;

  ngAfterViewInit(): void {
    window.addEventListener('keydown', this.onKeydown);
    const viewport = this.viewport()?.nativeElement;
    viewport?.addEventListener('touchstart', this.onTouchStart, { passive: true });
    viewport?.addEventListener('touchend', this.onTouchEnd, { passive: true });
    viewport?.addEventListener('wheel', this.onWheel, { passive: true });
  }

  ngOnDestroy(): void {
    window.removeEventListener('keydown', this.onKeydown);
    const viewport = this.viewport()?.nativeElement;
    viewport?.removeEventListener('touchstart', this.onTouchStart);
    viewport?.removeEventListener('touchend', this.onTouchEnd);
    viewport?.removeEventListener('wheel', this.onWheel);
  }

  /** Two-digit label for a slide position. */
  protected label(position: number): string {
    return String(position + 1).padStart(2, '0');
  }

  /** One slide width per step; percentages resolve against the track width. */
  protected trackTransform(): string {
    return `translate3d(calc(${-this.index()} * (var(--work-slide) + var(--work-gap))), 0, 0)`;
  }

  protected descOf(project: Project): string {
    return project.i18n?.[this.language.lang()]?.desc ?? project.desc;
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

  /** Clicking a peeking slide brings it in; clicking the active one opens its details. */
  protected onSlideClick(position: number): void {
    if (position !== this.index()) {
      this.goTo(position);
    }
  }

  protected onFrameClick(event: Event, position: number): void {
    event.stopPropagation();
    if (position !== this.index()) {
      this.goTo(position);
      return;
    }
    this.openDetails(this.projects[position]);
  }

  private openDetails(project: Project | undefined): void {
    if (project) {
      this.projectModal.open(project);
    }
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
    this.touchStartX = event.changedTouches[0]?.clientX ?? 0;
  };

  private readonly onTouchEnd = (event: TouchEvent): void => {
    const difference = (event.changedTouches[0]?.clientX ?? 0) - this.touchStartX;
    if (Math.abs(difference) > SWIPE_THRESHOLD_PX) {
      if (difference < 0) {
        this.next();
      } else {
        this.prev();
      }
    }
  };

  /** Trackpad swipe: horizontal deltas, one project per gesture. */
  private readonly onWheel = (event: WheelEvent): void => {
    const horizontal = Math.abs(event.deltaX) > Math.abs(event.deltaY);
    const delta = horizontal ? event.deltaX : event.shiftKey ? event.deltaY : 0;
    if (Math.abs(delta) < WHEEL_THRESHOLD_PX) {
      return;
    }
    const now = Date.now();
    if (now < this.wheelLockUntil) {
      return;
    }
    this.wheelLockUntil = now + WHEEL_COOLDOWN_MS;
    if (delta > 0) {
      this.next();
    } else {
      this.prev();
    }
  };
}
