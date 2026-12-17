/*
 * Copyright 2026 HM Revenue & Customs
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

import org.mongodb.scala.*
import org.mongodb.scala.bson.conversions.Bson
import org.mongodb.scala.model.*
import org.mongodb.scala.model.Filters.*
import org.mongodb.scala.result.UpdateResult
import org.quartz.{DisallowConcurrentExecution, Job, JobExecutionContext}
import play.api.Logging
import uk.gov.hmrc.crdlcache.config.JobConfig.*
import uk.gov.hmrc.crdlcache.config.{AppConfig, JobConfig, ListConfig}
import uk.gov.hmrc.crdlcache.models.errors.MongoError
import uk.gov.hmrc.crdlcache.repositories.{
  CorrespondenceListsRepository,
  LastUpdatedRepository,
  StandardCodeListsRepository
}
import uk.gov.hmrc.mongo.MongoComponent
import uk.gov.hmrc.mongo.lock.{LockService, MongoLockRepository}
import uk.gov.hmrc.mongo.play.json.PlayMongoRepository
import uk.gov.hmrc.mongo.transaction.{TransactionConfiguration, Transactions}

import javax.inject.Inject
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Success}

@DisallowConcurrentExecution
class DomainPhaseMigrationJob @Inject() (
  val appConfig: AppConfig,
  val mongoComponent: MongoComponent,
  val lockRepository: MongoLockRepository,
  val lastUpdatedRepository: LastUpdatedRepository,
  val codeListsRepository: StandardCodeListsRepository,
  val corrListsRepository: CorrespondenceListsRepository
)(using ExecutionContext)
  extends Job,
    Transactions,
    Logging,
    LockService {

  given TransactionConfiguration = TransactionConfiguration.strict

  override val lockId: String = "domain-phase-migration"
  override val ttl: Duration  = 1.hour

  private def nullOrMissing(fieldName: String) =
    or(equal(fieldName, null), exists(fieldName, false))

  private def getJobConfig(name: String): Option[JobConfig] =
    appConfig.jobConfigs.find(_.name == name)

  private def withListConfigs[A](
    session: ClientSession,
    repository: PlayMongoRepository[_],
    jobName: String
  )(
    f: (ClientSession, PlayMongoRepository[_], ListConfig) => Future[UpdateResult]
  ): Future[Unit] =
    getJobConfig(jobName)
      .collect {
        case CodeListJob(name, schedule, lists) =>
          updateAll(session, repository, lists)(f)
        case CorrespondenceListJob(name, schedule, lists) =>
          updateAll(session, repository, lists)(f)
      }
      .getOrElse {
        logger.info(s"Unable to find job configuration for $jobName")
        Future.unit
      }

  private def addDomainPhase(
    session: ClientSession,
    repository: PlayMongoRepository[_],
    listConfig: ListConfig
  ): Future[UpdateResult] = {
    logger.info(
      s"""Updating ${repository.getClass.getSimpleName} records for ${listConfig.code} to domain = ${listConfig.domainPhase.domain}, phase = ${listConfig.domainPhase.phase}"""
    )
    repository.collection
      .updateMany(
        session,
        and(
          nullOrMissing("domain"),
          nullOrMissing("phase"),
          equal("codeListCode", listConfig.code.code)
        ),
        Updates.combine(
          Updates.set("domain", listConfig.domainPhase.domain.value),
          Updates.set("phase", listConfig.domainPhase.phase.value)
        )
      )
      .toFuture()
  }

  private def updateAll[A](
    session: ClientSession,
    repository: PlayMongoRepository[_],
    list: List[A]
  )(
    f: (ClientSession, PlayMongoRepository[_], A) => Future[UpdateResult]
  ): Future[Unit] =
    list // Do updates sequentially; I'm not convinced the Mongo driver can handle concurrent updates in a transaction
      .foldLeft(Future.successful(Vector.empty[UpdateResult])) { case (updates, next) =>
        for {
          results <- updates
          result  <- f(session, repository, next)
        } yield results :+ result
      }
      .transform {
        case Success(updateResults) if updateResults.exists(!_.wasAcknowledged()) =>
          Failure(MongoError.NotAcknowledged)
        case Success(updateResults) =>
          Success(())
        case Failure(exception) =>
          Failure(exception)
      }

  private def addDomainPhaseToCodelists(session: ClientSession): Future[Unit] =
    withListConfigs(session, codeListsRepository, "import-seed-codelists")(addDomainPhase)

  private def addDomainPhaseToCorrespondenceLists(session: ClientSession): Future[Unit] =
    withListConfigs(session, corrListsRepository, "import-seed-correspondence-lists")(addDomainPhase)

  private def addDomainPhaseToLastUpdated(session: ClientSession): Future[Unit] = {
    for {
      _ <- withListConfigs(session, lastUpdatedRepository, "import-seed-codelists")(addDomainPhase)
      _ <- withListConfigs(session, lastUpdatedRepository, "import-seed-correspondence-lists")(addDomainPhase)
    } yield ()
  }

  private[schedulers] def runMigrations(): Future[Unit] =
    withLock {
      withSessionAndTransaction { session =>
        logger.info("Migrating codelists to add domain and phase")
        for {
          _ <- addDomainPhaseToCodelists(session)
          _ <- addDomainPhaseToCorrespondenceLists(session)
          _ <- addDomainPhaseToLastUpdated(session)
          _ = logger.info("Migrated codelist data successfully")
        } yield ()
      }
    }.map {
      _.getOrElse {
        logger.info(s"$lockId job lock could not be obtained")
      }
    }

  override def execute(context: JobExecutionContext): Unit =
    Await.result(
      runMigrations(),
      Duration.Inf
    )
}
