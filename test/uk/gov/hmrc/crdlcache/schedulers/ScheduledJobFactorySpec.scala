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

import org.mockito.ArgumentMatchers.eq as equalTo
import org.mockito.Mockito.when
import org.quartz.spi.TriggerFiredBundle
import org.quartz.{JobDataMap, JobDetail, Scheduler}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.must.Matchers
import org.scalatestplus.mockito.MockitoSugar
import play.api.inject.Injector
import uk.gov.hmrc.crdlcache.config.CodeListConfig
import uk.gov.hmrc.crdlcache.config.JobConfig.{CodeListJob, CustomsOfficeListJob}
import uk.gov.hmrc.crdlcache.models.CodeListCode.{BC08, BC66}
import uk.gov.hmrc.crdlcache.models.CodeListOrigin.SEED
import uk.gov.hmrc.crdlcache.models.DomainPhase.{Excise42, NCTS6}

class ScheduledJobFactorySpec extends AnyFlatSpec with Matchers with MockitoSugar {
  "ScheduledJobFactory" should "instantiate jobs using the standard codelists job factory" in {
    val jobConfig: CodeListJob = CodeListJob(
      "import-seed-codelists",
      "0 0 4 * * ? 2099",
      List(
        CodeListConfig(Excise42, BC08, SEED, "CountryCode"),
        CodeListConfig(Excise42, BC66, SEED, "ExciseProductsCategoryCode")
      )
    )

    val bundle    = mock[TriggerFiredBundle]
    val jobDetail = mock[JobDetail]
    when(bundle.getJobDetail).thenReturn(jobDetail)
    when(jobDetail.getJobClass).thenReturn(classOf[ImportStandardCodeListsJob])
    when(jobDetail.getJobDataMap).thenReturn(new JobDataMap(java.util.Map.of("config", jobConfig)))

    val standardJobFactory = mock[ImportStandardCodeListsJob.Factory]
    val job                = mock[ImportStandardCodeListsJob]
    when(standardJobFactory(equalTo(jobConfig))).thenReturn(job)

    val customsOfficeJobFactory  = mock[ImportCustomsOfficesListJob.Factory]
    val correspondenceJobFactory = mock[ImportCorrespondenceListsJob.Factory]

    val scheduler = mock[Scheduler]
    val factory = new ScheduledJobFactory(
      mock[Injector],
      standardJobFactory,
      customsOfficeJobFactory,
      correspondenceJobFactory
    )
    val result = factory.newJob(bundle, scheduler)

    result mustBe job
  }

  it should "instantiate jobs using the customs office job factory" in {
    val jobConfig: CustomsOfficeListJob = CustomsOfficeListJob(
      "import-ncts-codelists",
      "0 0 4 * * ? 2099",
      NCTS6
    )

    val bundle    = mock[TriggerFiredBundle]
    val jobDetail = mock[JobDetail]
    when(bundle.getJobDetail).thenReturn(jobDetail)
    when(jobDetail.getJobClass).thenReturn(classOf[ImportCustomsOfficesListJob])
    when(jobDetail.getJobDataMap).thenReturn(new JobDataMap(java.util.Map.of("config", jobConfig)))

    val standardJobFactory = mock[ImportStandardCodeListsJob.Factory]

    val customsOfficeJobFactory = mock[ImportCustomsOfficesListJob.Factory]
    val job                     = mock[ImportCustomsOfficesListJob]
    when(customsOfficeJobFactory(equalTo(jobConfig))).thenReturn(job)

    val correspondenceJobFactory = mock[ImportCorrespondenceListsJob.Factory]

    val scheduler = mock[Scheduler]
    val factory = new ScheduledJobFactory(
      mock[Injector],
      standardJobFactory,
      customsOfficeJobFactory,
      correspondenceJobFactory
    )
    val result = factory.newJob(bundle, scheduler)

    result mustBe job
  }

  it should "instantiate jobs using Play Framework's Guice injector when they don't require a factory" in {
    val bundle    = mock[TriggerFiredBundle]
    val jobDetail = mock[JobDetail]
    when(bundle.getJobDetail).thenReturn(jobDetail)
    when(jobDetail.getJobClass).thenReturn(classOf[DomainPhaseMigrationJob])

    val injector = mock[Injector]
    val job      = mock[DomainPhaseMigrationJob]
    when(injector.instanceOf(classOf[DomainPhaseMigrationJob])).thenReturn(job)

    val scheduler                = mock[Scheduler]
    val standardJobFactory       = mock[ImportStandardCodeListsJob.Factory]
    val correspondenceJobFactory = mock[ImportCorrespondenceListsJob.Factory]
    val customsOfficeJobFactory  = mock[ImportCustomsOfficesListJob.Factory]

    val factory = new ScheduledJobFactory(
      injector,
      standardJobFactory,
      customsOfficeJobFactory,
      correspondenceJobFactory
    )

    val result = factory.newJob(bundle, scheduler)

    result mustBe job
  }
}
