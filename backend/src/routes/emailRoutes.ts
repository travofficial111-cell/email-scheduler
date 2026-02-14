import { Router } from 'express';
import { PrismaClient } from '@prisma/client';
import { Queue } from 'bullmq';

const router = Router();
const prisma = new PrismaClient();
const emailQueue = new Queue('emailQueue', {
  connection: {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379'),
  },
});

// Get all email jobs
router.get('/', async (req, res) => {
  try {
    const jobs = await prisma.emailJob.findMany({
      orderBy: { scheduledAt: 'asc' },
    });
    res.json(jobs);
  } catch (error) {
    res.status(500).json({ error: 'Failed to fetch email jobs' });
  }
});

// Create a new email job
router.post('/', async (req, res) => {
  const { to, subject, body, scheduledAt } = req.body;
  try {
    const job = await prisma.emailJob.create({
      data: { to, subject, body, scheduledAt: new Date(scheduledAt) },
    });

    // Add to queue
    await emailQueue.add('sendEmail', { id: job.id }, { delay: new Date(scheduledAt).getTime() - Date.now() });

    res.json(job);
  } catch (error) {
    res.status(500).json({ error: 'Failed to create email job' });
  }
});

// Update an email job
router.put('/:id', async (req, res) => {
  const { id } = req.params;
  const { to, subject, body, scheduledAt } = req.body;
  try {
    const job = await prisma.emailJob.update({
      where: { id: parseInt(id) },
      data: { to, subject, body, scheduledAt: new Date(scheduledAt) },
    });
    res.json(job);
  } catch (error) {
    res.status(500).json({ error: 'Failed to update email job' });
  }
});

// Delete an email job
router.delete('/:id', async (req, res) => {
  const { id } = req.params;
  try {
    await prisma.emailJob.delete({
      where: { id: parseInt(id) },
    });
    res.json({ message: 'Email job deleted' });
  } catch (error) {
    res.status(500).json({ error: 'Failed to delete email job' });
  }
});

export default router;
