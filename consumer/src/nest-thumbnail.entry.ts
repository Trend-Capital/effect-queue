// The entry file of the threads and processes of `nest-server.ts`.
import 'reflect-metadata';
import { serveProcessors } from '@effect-queue/nestjs/sandbox';
import { Images, ThumbnailModule } from './nest-thumbnail.ts';

await serveProcessors(ThumbnailModule, Images);
