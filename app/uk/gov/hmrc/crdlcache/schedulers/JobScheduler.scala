/*
 * Copyright 2025 HM Revenue & Customs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package uk.gov.hmrc.crdlcache.schedulers

import org.quartz.*
import org.quartz.JobBuilder.newJob
import org.quartz.Trigger.TriggerState
import org.quartz.TriggerBuilder.newTrigger
import play.api.Logging
import play.api.inject.ApplicationLifecycle
import uk.gov.hmrc.crdlcache.config.AppConfig
import uk.gov.hmrc.crdlcache.config.JobConfig.*

import javax.inject.{Inject, Singleton}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

@Singleton
class JobScheduler @Inject() (
  lifecycle: ApplicationLifecycle,
  schedulerFactory: SchedulerFactory,
  jobFactory: ScheduledJobFactory,
  config: AppConfig
)(using
  ec: ExecutionContext
) extends Logging {
  private val quartz: Scheduler = schedulerFactory.getScheduler

  def triggerImport(jobName: String): Boolean = {
    val jobKey    = new JobKey(jobName, null)
    val jobExists = quartz.checkExists(jobKey)
    if (jobExists) { quartz.triggerJob(jobKey) }
    jobExists
  }

  def getJobStatus(jobName: String): JobStatus = {
    val triggers = quartz.getTriggersOfJob(new JobKey(jobName, null)).asScala
    val triggerState = triggers.headOption
      .map(trigger => quartz.getTriggerState(trigger.getKey))
      .getOrElse(TriggerState.NONE)
    JobStatus(triggerState)
  }

  if (config.migrationJobEnabled) {
    val migrationJobDetail = newJob(classOf[DomainPhaseMigrationJob])
      .withIdentity("domain-phase-migration")
      .build()

    val migrationJobTrigger = newTrigger()
      .forJob(migrationJobDetail)
      .build()

    quartz.scheduleJob(migrationJobDetail, migrationJobTrigger)

    while (quartz.getTriggerState(migrationJobTrigger.getKey) != TriggerState.NORMAL) {
      Thread.onSpinWait()
    }
  }

  // Start Scheduler
  private def startScheduler(): Unit = {
    quartz.setJobFactory(jobFactory)

    lifecycle.addStopHook(() => Future(quartz.shutdown()))

    config.jobConfigs.foreach {
      case jobConfig @ CodeListJob(name, schedule, lists) =>
        val jobDetail = newJob(classOf[ImportStandardCodeListsJob]).withIdentity(name).build()
        jobDetail.getJobDataMap.put("config", jobConfig)
        val jobSchedule = CronScheduleBuilder.cronSchedule(schedule)
        val trigger = newTrigger()
          .forJob(jobDetail)
          .withSchedule(jobSchedule)
          .build()
        quartz.scheduleJob(jobDetail, trigger)

      case jobConfig @ CorrespondenceListJob(name, schedule, lists) =>
        val jobDetail = newJob(classOf[ImportCorrespondenceListsJob]).withIdentity(name).build()
        jobDetail.getJobDataMap.put("config", jobConfig)
        val jobSchedule = CronScheduleBuilder.cronSchedule(schedule)
        val trigger = newTrigger()
          .forJob(jobDetail)
          .withSchedule(jobSchedule)
          .build()
        quartz.scheduleJob(jobDetail, trigger)

      case jobConfig @ CustomsOfficeListJob(name, schedule, domainPhase) =>
        val jobDetail = newJob(classOf[ImportCustomsOfficesListJob]).withIdentity(name).build()
        jobDetail.getJobDataMap.put("config", jobConfig)
        val jobSchedule = CronScheduleBuilder.cronSchedule(schedule)
        val trigger = newTrigger()
          .forJob(jobDetail)
          .withSchedule(jobSchedule)
          .build()
        quartz.scheduleJob(jobDetail, trigger)
    }

    quartz.start()
  }

  startScheduler()
}
