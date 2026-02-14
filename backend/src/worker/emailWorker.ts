import { Worker } from 'bullmq';
import { PrismaClient } from '@prisma/client';
import nodemailer from 'nodemailer';

const prisma = new PrismaClient();

const transporter = nodemailer.createTransporter({
  service: 'gmail', // or your email service
  auth: {
    user: process.env.EMAIL_USER,
    pass: process.env.EMAIL_PASS,
  },
});

export const startWorker = () => {
  const worker = new Worker('emailQueue', async (job) => {
    const { id } = job.data;
    const emailJob = await prisma.emailJob.findUnique({ where: { id } });

    if (!emailJob) {
      throw new Error('Email job not found');
    }

    try {
      await transporter.sendMail({
        from: process.env.EMAIL_USER,
        to: emailJob.to,
        subject: emailJob.subject,
        text: emailJob.body,
      });

      await prisma.emailJob.update({
        where: { id },
        data: { status: 'sent' },
      });
    } catch (error) {
      await prisma.emailJob.update({
        where: { id },
        data: { status: 'failed' },
      });
      throw error;
    }
  }, {
    connection: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379'),
    },
  });

  worker.on('completed', (job) => {
    console.log(`Email job ${job.id} completed`);
  });

  worker.on('failed', (job, err) => {
    console.log(`Email job ${job?.id} failed: ${err.message}`);
  });
};
