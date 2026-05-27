package ru.antonov.email_service.service;

import jakarta.mail.internet.MimeMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;

import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

import ru.antonov.email_service.kafka.event.*;

import java.time.format.DateTimeFormatter;
import java.util.Arrays;

@Service
@RequiredArgsConstructor
@Slf4j
public class EmailService {
    @Value("${spring.application.sender-email}")
    private String senderEmail;

    private final JavaMailSender mailSender;

    private void sendEmail(String subject, String text, String[] sendTo) {
        MimeMessage message = mailSender.createMimeMessage();

        try {
            MimeMessageHelper helper = new MimeMessageHelper(message, true, "UTF-8");
            helper.setTo(sendTo);
            helper.setSubject(subject);
            helper.setText(text, true);
            helper.setFrom(senderEmail);
            mailSender.send(message);
        } catch (Exception ex) {
            log.error("Ошибка при отправке письма пользователям {}: {}", Arrays.toString(sendTo), ex.getMessage());
        }
    }

    /**
     * Формирует и отправляет владельцу билета уведомление об успешном бронировании.
     *
     * @param event событие с данными забронированного билета, рейса и получателя письма
     */
    public void sendTicketBookedNotification(TicketBookedEvent event) {
        String subject = "Уведомление о бронировании билета на поезд";

        String htmlText = String.format("<p>Добрый день, %s!</p>" +
                        "<p>Вы купили билет на рейс №%s:</p>" +
                        "<p>Отправление со станции %s(%s). Прибытие - на станцию %s(%s):</p>" +
                        "<p>Стоимость билета: %s. Место: %s. Время бронирования: %s</p>",
                event.getOwnerFullName(), event.getCruiseNumber(), event.getFromStation(), event.getFromLocation(), event.getToStation(),
                event.getToLocation(), event.getFare(), event.getSeatNumber(),
                event.getBookedAt().format(DateTimeFormatter.ofPattern("MM.dd.yyyy HH:mm"))
        );

        sendEmail(subject, htmlText, new String[]{event.getOwnerEmail()});
    }


    /**
     * Формирует и отправляет пассажирам уведомление об изменении времени остановки рейса.
     *
     * @param event событие с данными измененного рейса и списком получателей письма
     */
    public void sendCruiseUpdatedNotification(CruiseUpdatedEvent event) {
        String subject = "Уведомление об изменении рейса";

        String htmlText = String.format("<p>Добрый день!" +
                        "<p>Произошли изменения рейса №%s:</p>" +
                        "<p>на станцию %s (%s). Старое время прибытия - %s, старое время отправления - %s.</p>" +
                        "<p>Новое время прибытия - %s, новое время отправления - %s.</p>",
                event.getCruiseNumber(), event.getUpdatedStopName(), event.getUpdatedStopLocation(),
                event.getOldArrival(), event.getOldDeparture(), event.getNewArrival(), event.getNewDeparture()
        );

        sendEmail(
                subject,
                htmlText,
                event.getTargetUsers().stream()
                        .map(CruiseUpdatedEvent.User::getEmail)
                        .toList()
                        .toArray(new String[0])
        );
    }

    /**
     * Формирует и отправляет владельцу билета уведомление о неудачной попытке бронирования.
     *
     * @param event событие с данными попытки бронирования и причиной ошибки
     */
    public void sendTicketFailedToBookNotification(TicketFailedEvent event) {
        String subject = "Уведомление о неудачном бронировании билета на поезд";

        String htmlText = String.format("<p>Добрый день, %s!</p>" +
                        "<p>Вы пытались купить билет на рейс №%s:</p>" +
                        "<p>Отправление со станции %s(%s). Прибытие - на станцию %s(%s):</p>" +
                        "<p>Место: %s.</p>" +
                        "<p>К сожалению, приобрести билет не удалось. %s</p>",
                event.getOwnerFullName(), event.getCruiseNumber(), event.getFromStation(),
                event.getFromLocation(), event.getToStation(), event.getToLocation(), event.getSeatNumber(),
                event.getErrorMessage()
        );

        sendEmail(subject, htmlText, new String[]{event.getOwnerEmail()});
    }

    /**
     * Формирует и отправляет владельцу билета уведомление об успешном возврате билета.
     *
     * @param event событие с данными возвращенного билета и суммой возврата
     */
    public void sendTicketCancelledNotification(TicketCancelledEvent event) {
        String subject = "Уведомление о возврате билета";

        String htmlText = String.format("<p>Добрый день, %s!</p>" +
                        "<p>Билет на место %s рейса №%s (отправление с %s(%s), прибытие в %s(%s)) был сдан</p>" +
                        "<p>Денежные средства в количестве %s были возвращены на вашу карту</p>",
                event.getOwnerFullName(), event.getSeatNumber(), event.getCruiseNumber(), event.getFromLocation(),
                event.getFromStation(), event.getToLocation(), event.getToStation(), event.getAmount());

        sendEmail(subject, htmlText, new String[]{event.getOwnerEmail()});
    }

    /**
     * Формирует и отправляет владельцу билета уведомление о неудачной попытке возврата.
     *
     * @param event событие с данными попытки возврата, суммой и причиной ошибки
     */
    public void sendTicketFailedToCancelNotification(TicketFailedToCancelEvent event) {
        String subject = "Уведомление о неудачном возврате билета";

        String htmlText = String.format("<p>Добрый день, %s!</p>" +
                        "<p>Вы пытались вернуть билет на рейс №%s:</p>" +
                        "<p>Отправление со станции %s(%s). Прибытие - на станцию %s(%s):</p>" +
                        "<p>Место: %s.</p>" +
                        "<p>К сожалению, вернуть билет не удалось. Денежные средства в размере %s " +
                        "не были возвращены. Причина: %s</p>",
                event.getOwnerFullName(), event.getCruiseNumber(), event.getFromStation(), event.getFromLocation(), event.getToStation(),
                event.getToLocation(), event.getSeatNumber(), event.getAmount(), event.getErrorMessage()
        );

        sendEmail(subject, htmlText, new String[]{event.getOwnerEmail()});
    }
}
