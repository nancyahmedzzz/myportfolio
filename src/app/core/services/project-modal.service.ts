import { DOCUMENT } from '@angular/common';
import { Injectable, inject, signal } from '@angular/core';
import { Project } from '../models/portfolio.models';

/** Opens and closes the project details dialog. */
@Injectable({ providedIn: 'root' })
export class ProjectModalService {
  private readonly document = inject(DOCUMENT);
  private readonly currentProject = signal<Project | null>(null);

  readonly project = this.currentProject.asReadonly();

  open(project: Project): void {
    this.currentProject.set(project);
    this.document.body.style.overflow = 'hidden';
  }

  close(): void {
    if (!this.currentProject()) {
      return;
    }
    this.currentProject.set(null);
    this.document.body.style.overflow = '';
  }
}
