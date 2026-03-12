package ru.antonov.email_service.service;

import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;

import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;
import ru.antonov.kafka.events.CruiseUpdated;
import ru.antonov.kafka.events.TicketPurchased;

import java.util.Arrays;
import ru.antonov.kafka.User;
import ru.antonov.kafka.events.TicketReturned;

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
        } catch (MessagingException ex) {
            log.error("Ошибка при отправке письма пользователям {}: {}", Arrays.toString(sendTo), ex.getMessage());
        }
    }

    public void sendTicketPurchasedNotification(TicketPurchased event) {
        String subject = "Уведомление о покупке билета на поезд";

        String htmlText = String.format("<p>Добрый день, %s %s!</p>" +
                        "<p>Вы купили билет на рейс №%s %s-%s:</p>" +
                        "<p>Отправление со станции %s(%s). Прибытие - на станцию %s(%s):</p>" +
                        "<p>Стоимость билета: %s</p>",
                event.getUser().getName(), event.getUser().getSurname(), event.getCruise().getNumber(),
                event.getCruise().getStartLocation(), event.getCruise().getEndLocation(),
                event.getDepartureStationName(), event.getDepartureStationLocation(),
                event.getArrivalStationName(), event.getArrivalStationLocation(), event.getFare());

        sendEmail(subject, htmlText, new String[]{event.getUser().getEmail()});
    }

    public void sendTicketReturnedNotification(TicketReturned event) {
        String subject = "Уведомление о сдаче билета на поезд";

        String htmlText = String.format("<p>Добрый день, %s %s!</p>" +
                        "<p>Вы сдали билет на рейс №%s %s-%s:</p>" +
                        "<p>Денежные средства в количестве %s был возвращены на вашу карту</p>",
                event.getUser().getName(), event.getUser().getSurname(),
                event.getCruise().getNumber(), event.getCruise().getStartLocation(), event.getCruise().getEndLocation(),
                event.getFare());

        sendEmail(subject, htmlText, new String[]{event.getUser().getEmail()});
    }

    public void sendCruiseUpdatedNotification(CruiseUpdated event) {
        String subject = "Уведомление об изменении рейса";

        String htmlText = String.format("<p>Добрый день!" +
                        "<p>Произошли изменения во времени прибытия рейса №%s %s-%s:</p>" +
                        "<p>на станцию %s (%s). Старое время прибытия - %s, старое время отправления - %s.</p>" +
                        "<p>Новое время прибытия - %s, новое время отправления - %s.</p>",
                        event.getCruise().getNumber(), event.getCruise().getStartLocation(), event.getCruise().getEndLocation(),
                        event.getUpdatedStopStationName(), event.getUpdatedStopStationLocation(),
                        event.getOldPlannedArrival(), event.getOldPlannedDeparture(),
                        event.getNewPlannedArrival(), event.getNewPlannedDeparture()
                );

        sendEmail(
                subject,
                htmlText,
                event.getTargetUsers().stream().map(User::getEmail).toList().toArray(new String[0])
        );
    }
}
