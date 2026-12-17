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

package uk.gov.hmrc.crdlcache.config

import com.typesafe.config.Config
import play.api.Configuration
import uk.gov.hmrc.crdlcache.config.JobConfig.*
import uk.gov.hmrc.crdlcache.models.*
import uk.gov.hmrc.play.bootstrap.config.ServicesConfig

import java.time.LocalDate
import javax.inject.{Inject, Singleton}

@Singleton
class AppConfig @Inject() (val config: Configuration) extends ServicesConfig(config) {
  val appName: String = config.get[String]("appName")

  val dpsUrl: String         = baseUrl("dps-api")
  val dpsRefDataPath: String = config.get[String]("microservice.services.dps-api.ref-data-path")
  val dpsCustomsOfficesPath: String =
    config.get[String]("microservice.services.dps-api.customs-offices-path")
  val dpsClientId: String     = config.get[String]("microservice.services.dps-api.clientId")
  val dpsClientSecret: String = config.get[String]("microservice.services.dps-api.clientSecret")

  val defaultLastUpdated: LocalDate =
    LocalDate.parse(config.get[String]("last-updated-date.default"))

  val customsOfficesPageSize: Int = config.get[Int]("customsOfficesPageSize")

  val migrationJobEnabled = config.get[Boolean]("domain-phase-migration.enabled")

  private def loadListConfigs[T](config: Configuration)(mapper: (DomainPhase, Config) => T): List[T] = {
    config.subKeys
      .filterNot(Set("schedule", "type"))
      .flatMap { regimeKey =>
        val domain      = Domain(config.get[String](s"$regimeKey.domain"))
        val phase       = Phase(config.get[String](s"$regimeKey.phase"))
        val domainPhase = DomainPhase(domain, phase)
        config
          .get[Seq[Config]](s"$regimeKey.lists")
          .map(mapper(domainPhase, _))
      }
      .toList
  }

  val jobConfigs: List[JobConfig] = {
    val jobKeys = config.get[Configuration]("jobs").subKeys
    jobKeys.toList.map { jobKey =>
      val jobConfig = config.get[Configuration](s"jobs.$jobKey")
      val jobType   = JobType.valueOf(jobConfig.get[String]("type"))
      val schedule  = jobConfig.get[String]("schedule")
      jobType match {
        case JobType.CUSTOMS_OFFICE =>
          val domain      = Domain(jobConfig.get[String]("domain"))
          val phase       = Phase(jobConfig.get[String]("phase"))
          val domainPhase = DomainPhase(domain, phase)
          CustomsOfficeListJob(jobKey, schedule, domainPhase)

        case JobType.CODE_LIST =>
          CodeListJob(
            jobKey,
            schedule,
            loadListConfigs(jobConfig) { (domainPhase, listConfig) =>
              CodeListConfig(
                domainPhase,
                CodeListCode(listConfig.getString("code")),
                CodeListOrigin.valueOf(listConfig.getString("origin")),
                listConfig.getString("keyProperty")
              )
            }
          )

        case JobType.CORRESPONDENCE_LIST =>
          CorrespondenceListJob(
            jobKey,
            schedule,
            loadListConfigs(jobConfig) { (domainPhase, listConfig) =>
              CorrespondenceListConfig(
                domainPhase,
                CodeListCode(listConfig.getString("code")),
                CodeListOrigin.valueOf(listConfig.getString("origin")),
                listConfig.getString("keyProperty"),
                listConfig.getString("valueProperty")
              )
            }
          )
      }
    }
  }
}
